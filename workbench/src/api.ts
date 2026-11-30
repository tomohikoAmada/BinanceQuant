import capabilitiesJson from "./generated/capabilities.json";
import type {
  AlignedCapabilityManifest,
  ChartWindowResponse,
  DataRootInspection,
  PerfBenchmarkReport,
  ResearchWorkspaceInspection,
  WorkbenchConfig,
} from "./types";

declare global {
  interface Window {
    __TAURI_INTERNALS__?: unknown;
  }
}

export function isTauriRuntime(): boolean {
  return typeof window !== "undefined" && Boolean(window.__TAURI_INTERNALS__);
}

async function tauriInvoke<T>(cmd: string, args: Record<string, unknown> = {}): Promise<T> {
  const { invoke } = await import("@tauri-apps/api/core");
  return invoke<T>(cmd, args);
}

export async function pickFolderDialog(title: string, defaultPath?: string): Promise<string | null> {
  if (!isTauriRuntime()) {
    return window.prompt(title, defaultPath ?? "");
  }
  const { open } = await import("@tauri-apps/plugin-dialog");
  const selected = await open({ directory: true, multiple: false, title, defaultPath });
  return typeof selected === "string" ? selected : null;
}

export async function getInitialConfig(): Promise<WorkbenchConfig> {
  if (isTauriRuntime()) {
    return tauriInvoke<WorkbenchConfig>("get_initial_config");
  }
  return {
    default_data_root: "/Users/amada/binance-mcp-data",
    default_workspace_root: "/tmp/binance-research-workspace",
    default_recorder_bin: "binance-data-mcp",
    default_python_bin: "python3",
    default_research_script: "scripts/bq_research_mcp.py",
    platform: "browser-preview",
  };
}

export async function getAlignedCapabilities(): Promise<AlignedCapabilityManifest> {
  if (isTauriRuntime()) {
    return tauriInvoke<AlignedCapabilityManifest>("get_aligned_capabilities");
  }
  return capabilitiesJson as unknown as AlignedCapabilityManifest;
}

export async function inspectDataRoot(path: string, offline: boolean): Promise<DataRootInspection> {
  if (isTauriRuntime()) {
    return tauriInvoke<DataRootInspection>("inspect_data_root", { path, offline });
  }
  return {
    status: "OK",
    root_path: path,
    recorder_root: `${path}/recorder`,
    source_kind: "browser_preview_stub",
    revision_id: "preview-rev",
    manifest_sha256: "preview",
    manifest_sha_verified: true,
    markets: ["spot", "usdm"],
    symbols: ["BTCUSDT", "ETHUSDT", "SOLUSDT"],
    streams: ["book_ticker", "agg_trade", "diff_depth", "mark_price"],
    partitions_total: 2,
    indexed_chunks_total: 2,
    locally_cached_raw_total: 2,
    verified_chunks_total: 2,
    missing_chunks_total: 0,
    corrupted_chunks_total: 0,
    partial_files_ignored: 0,
    disk_usage: { recorder_bytes: 1024, vision_bytes: 0, rest_cache_bytes: 0, results_bytes: 0, jobs_bytes: 0, partial_files_count: 0 },
    partitions: [],
    chunks_sample: [],
    remote_paths_blocked_offline: 0,
    next_action: "Preview mode (launch Tauri desktop for native disk inspection)",
  };
}

export async function inspectResearchWorkspace(path: string): Promise<ResearchWorkspaceInspection> {
  if (isTauriRuntime()) {
    return tauriInvoke<ResearchWorkspaceInspection>("inspect_research_workspace", { path });
  }
  return {
    status: "OK",
    workspace_root: path,
    experiments_root: `${path}/research`,
    active_experiment_id: null,
    active_revision: 0,
    datasets_count: 0,
    experiments_count: 0,
    models_count: 0,
    runs_count: 0,
    jobs_count: 0,
    interrupted_jobs_count: 0,
    datasets: [],
    experiments: [],
    runs: [],
    jobs: [],
  };
}

export async function rebuildTickIndex(
  workspaceRoot: string,
  market: string,
  symbol: string,
  rowsCount = 50_000,
): Promise<Record<string, unknown>> {
  if (isTauriRuntime()) {
    return tauriInvoke("rebuild_tick_index", { workspaceRoot, market, symbol, rowsCount });
  }
  return { status: "OK", rows_indexed: rowsCount, elapsed_ms: 12.0 };
}

export async function queryChartWindow(
  workspaceRoot: string,
  market: string,
  symbol: string,
  startNs?: string,
  endNs?: string,
  maxBuckets = 420,
): Promise<ChartWindowResponse> {
  if (isTauriRuntime()) {
    return tauriInvoke<ChartWindowResponse>("query_chart_window", {
      workspaceRoot,
      market,
      symbol,
      startNs: startNs ?? null,
      endNs: endNs ?? null,
      maxBuckets,
    });
  }
  const baseNs = 1_795_800_000_000_000_000n;
  const pts = Array.from({ length: 120 }, (_, i) => {
    const px = 95000 + Math.sin(i * 0.15) * 40;
    return {
      ts_ns: (baseNs + BigInt(i) * 1_000_000_000n).toString(),
      ts_rel_s: i,
      open: px,
      high: px + 8,
      low: px - 8,
      close: px + 2,
      bid: px - 0.5,
      ask: px + 0.5,
      volume: 1.5,
      health: i >= 55 && i <= 62 ? 0 : 1,
      source: "preview",
    };
  });
  return {
    status: "OK",
    market,
    symbol,
    t0_ns: pts[0].ts_ns,
    t1_ns: pts[pts.length - 1].ts_ns,
    total_rows_in_window: 120,
    returned_buckets: 120,
    query_ms: 2.1,
    points: pts,
    gap_segments: [[pts[55].ts_ns, pts[63].ts_ns]],
  };
}

export async function runPerfBenchmark1m(workspaceRoot: string): Promise<PerfBenchmarkReport> {
  if (isTauriRuntime()) {
    return tauriInvoke<PerfBenchmarkReport>("run_perf_benchmark_1m", { workspaceRoot });
  }
  return { total_rows: 1_000_000, cold_index_ms: 420, zoom_p50_ms: 8.5, zoom_p95_ms: 14.2, zoom_max_ms: 18.0, zoom_iterations: 20, within_budget: true };
}

export async function mcpCallTool(params: {
  server: "recorder" | "research";
  cfg: WorkbenchConfig;
  dataRoot: string;
  workspaceRoot: string;
  toolName: string;
  arguments: Record<string, unknown>;
}): Promise<Record<string, unknown>> {
  if (!isTauriRuntime()) {
    throw new Error(`MCP call '${params.toolName}' requires Tauri desktop runtime or stdio bridge`);
  }
  const command = params.server === "recorder" ? params.cfg.default_recorder_bin : params.cfg.default_python_bin;
  const args =
    params.server === "recorder"
      ? ["serve"]
      : [params.cfg.default_research_script, "--workspace", params.workspaceRoot, "--data-root", params.dataRoot];
  const env: Record<string, string> = {
    BINANCE_MCP_DATA_DIR: params.dataRoot,
    BINANCE_RESEARCH_WORKSPACE: params.workspaceRoot,
  };
  return tauriInvoke<Record<string, unknown>>("mcp_call_tool", {
    server: params.server,
    command,
    args,
    env,
    toolName: params.toolName,
    arguments: params.arguments,
  });
}
