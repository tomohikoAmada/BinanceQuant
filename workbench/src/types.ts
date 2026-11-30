export type PageId = "data_catalog" | "market_replay" | "research_workspace" | "history_compare";
export type ClockMode = "strategy_visible" | "exchange_diagnostic";
export type TimezoneMode = "UTC" | "Local";

export interface WorkbenchConfig {
  default_data_root: string;
  default_workspace_root: string;
  default_recorder_bin: string;
  default_python_bin: string;
  default_research_script: string;
  platform: string;
}

export interface ChunkRecord {
  chunk_id: string;
  partition_id: string;
  market: string;
  symbol: string;
  stream: string;
  storage_id: string;
  relative_path: string;
  stored_sha256: string;
  stored_bytes: number;
  receive_min_ns?: string | null;
  receive_max_ns?: string | null;
  gap: boolean;
  ready: boolean;
  local_raw_exists: boolean;
  local_sidecar_exists: boolean;
  verified: boolean;
  status: string;
}

export interface PartitionSummary {
  partition_id: string;
  market: string;
  symbol: string;
  stream: string;
  indexed_chunks: number;
  cached_chunks: number;
  verified_chunks: number;
  gap_chunks: number;
  missing_chunks: number;
  resolution_mode: string;
}

export interface DataRootInspection {
  status: string;
  root_path: string;
  recorder_root: string;
  source_kind: string;
  revision_id: string | null;
  manifest_sha256: string | null;
  manifest_sha_verified: boolean;
  markets: string[];
  symbols: string[];
  streams: string[];
  partitions_total: number;
  indexed_chunks_total: number;
  locally_cached_raw_total: number;
  verified_chunks_total: number;
  missing_chunks_total: number;
  corrupted_chunks_total: number;
  partial_files_ignored: number;
  disk_usage: {
    recorder_bytes: number;
    vision_bytes: number;
    rest_cache_bytes: number;
    results_bytes: number;
    jobs_bytes: number;
    partial_files_count: number;
  };
  partitions: PartitionSummary[];
  chunks_sample: ChunkRecord[];
  remote_paths_blocked_offline: number;
  next_action: string;
}

export interface ResearchWorkspaceInspection {
  status: string;
  workspace_root: string;
  experiments_root: string;
  active_experiment_id: string | null;
  active_revision: number;
  datasets_count: number;
  experiments_count: number;
  models_count: number;
  runs_count: number;
  jobs_count: number;
  interrupted_jobs_count: number;
  datasets: Array<Record<string, unknown>>;
  experiments: Array<Record<string, unknown>>;
  runs: Array<Record<string, unknown>>;
  jobs: Array<Record<string, unknown>>;
}

export interface ReplayBarPoint {
  ts_ns: string;
  ts_rel_s: number;
  open: number;
  high: number;
  low: number;
  close: number;
  bid: number;
  ask: number;
  volume: number;
  health: number;
  source: string;
}

export interface ChartWindowResponse {
  status: string;
  market: string;
  symbol: string;
  t0_ns: string;
  t1_ns: string;
  total_rows_in_window: number;
  returned_buckets: number;
  query_ms: number;
  points: ReplayBarPoint[];
  gap_segments: [string, string][];
}

export interface PerfBenchmarkReport {
  total_rows: number;
  cold_index_ms: number;
  zoom_p50_ms: number;
  zoom_p95_ms: number;
  zoom_max_ms: number;
  zoom_iterations: number;
  within_budget: boolean;
}

export interface AlignedToolEntry {
  tool: string;
  description: string;
  server: "recorder" | "research";
  page: PageId;
  ui_entrypoint: string;
  sub_actions: string[];
  execution_modes: string[];
  markets: string[];
  inputSchema: Record<string, unknown>;
}

export interface EndpointCapability {
  endpoint_id: string;
  market: string;
  transport: string;
  method: string;
  base_url: string;
  path: string;
  required_params?: string[];
  optional_params?: string[];
  weight: string;
  auth: string;
  time_unit: string;
  qty_unit: string;
  status: string;
  notes?: string;
}

export interface AlignedCapabilityManifest {
  schema_version: string;
  app_name: string;
  recorder_tools_count: number;
  recorder_endpoints_count: number;
  research_tools_count: number;
  total_tools_aligned: number;
  aligned_digest: string;
  tools: AlignedToolEntry[];
  endpoints_catalog: EndpointCapability[];
}

/** Format decimal nanosecond string cleanly with BigInt without losing int64 precision in JS float. */
export function formatNsTimestamp(nsStr: string | null | undefined, tz: TimezoneMode): string {
  if (!nsStr || nsStr === "0") return "—";
  try {
    const ns = BigInt(nsStr);
    const ms = Number(ns / 1_000_000n);
    const subNs = Number(ns % 1_000_000n);
    const d = new Date(ms);
    if (Number.isNaN(d.getTime())) return nsStr;
    const base = tz === "UTC" ? d.toISOString().replace("T", " ").replace("Z", "") : d.toLocaleString();
    return `${base}.${String(Math.abs(subNs)).padStart(6, "0")} ${tz}`;
  } catch {
    return String(nsStr);
  }
}

export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let v = bytes;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i += 1;
  }
  return `${v.toFixed(i === 0 ? 0 : 2)} ${units[i]}`;
}
