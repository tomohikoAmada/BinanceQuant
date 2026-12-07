export type PageId =
  | "market_overview"
  | "market_replay"
  | "research_workspace"
  | "data_catalog"
  | "history_compare";
export type ClockMode = "strategy_visible" | "exchange_diagnostic";
export type ViewMode = "historical_full_window" | "causal_replay";
export type TimezoneMode = "UTC" | "Local";
export type ReplayTrackMode = "l2_orderbook" | "trade_klines" | "quote_mid";
export type ThemePreference = "system" | "light" | "dark";
export type ResolvedTheme = "light" | "dark";

export function toRecorderMarket(raw: string): "spot" | "usdm" | null {
  const s = (raw ?? "").trim().toLowerCase();
  if (s === "spot") return "spot";
  if (["usd_m", "usdm", "usd_m_perpetual", "um_perpetual", "futures_usdm", "um"].includes(s)) {
    return "usdm";
  }
  return null;
}

export function toResearchMarket(raw: string): "SPOT" | "USD_M_PERPETUAL" | null {
  const s = (raw ?? "").trim().toLowerCase();
  if (s === "spot") return "SPOT";
  if (["usd_m", "usdm", "usd_m_perpetual", "um_perpetual", "futures_usdm", "um"].includes(s)) {
    return "USD_M_PERPETUAL";
  }
  return null;
}

export interface WorkbenchConfig {
  default_data_root: string;
  default_workspace_root: string;
  default_recorder_bin: string;
  default_python_bin: string;
  default_research_script: string;
  python_resolved_from: string;
  recorder_resolved_from: string;
  app_cache_dir: string;
  benchmarks_dir: string;
  platform: string;
}

export interface ToolchainDiagnosticItem {
  name: string;
  ok: boolean;
  resolved_path: string;
  resolved_from: string;
  detail: string;
  remediation: string | null;
}

export interface ToolchainDiagnostics {
  ok: boolean;
  platform: string;
  items: ToolchainDiagnosticItem[];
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
  actual_sha256?: string | null;
  stored_bytes: number;
  actual_bytes?: number | null;
  receive_min_ns?: string | null;
  receive_max_ns?: string | null;
  gap: boolean;
  ready: boolean;
  local_raw_exists: boolean;
  local_sidecar_exists: boolean;
  verified: boolean;
  decodable: boolean;
  book_bridgeable: boolean;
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
  decoded_chunks: number;
  book_bridgeable_chunks: number;
  gap_chunks: number;
  missing_chunks: number;
  corrupted_chunks: number;
  chunks_index_sha_verified: boolean;
  resolution_mode: string;
}

export interface ExportedFileSummary {
  file_path: string;
  file_name: string;
  format: string;
  size_bytes: number;
  sha256: string;
  available_layers: string[];
  market: string | null;
  symbol: string | null;
  row_count_estimate: number;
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
  decoded_chunks_total: number;
  book_bridgeable_chunks_total: number;
  missing_chunks_total: number;
  corrupted_chunks_total: number;
  unknown_digest_chunks_total: number;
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
  exported_files: ExportedFileSummary[];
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
  legacy_index_warning: string | null;
  datasets: Array<Record<string, unknown>>;
  experiments: Array<Record<string, unknown>>;
  runs: Array<Record<string, unknown>>;
  jobs: Array<Record<string, unknown>>;
}

export interface IndexInventory {
  status: string;
  index_path: string;
  schema_version: string | null;
  markets: string[];
  symbols: string[];
  quotes_count: number;
  trades_count: number;
  l2_frames_count: number;
  min_ts_ns: string | null;
  max_ts_ns: string | null;
  warning: string | null;
}

export interface IndexImportSummary {
  status: string;
  index_path: string;
  schema_version: string;
  files_imported: string[];
  quotes_inserted: number;
  quotes_deduplicated?: number;
  trades_inserted: number;
  trades_deduplicated: number;
  l2_frames_inserted: number;
  l2_frames_deduplicated?: number;
  liquidations_inserted?: number;
  rows_read?: number;
  rows_accepted?: number;
  rows_rejected?: number;
  conflicts_detected?: number;
  first_error_line?: number | null;
  first_error_detail?: string | null;
  markets: string[];
  symbols: string[];
  elapsed_ms: number;
}

export interface ReplayBarPoint {
  ts_ns: string;
  last_ts_ns: string;
  ts_rel_s: number;
  open: number;
  high: number;
  low: number;
  close: number;
  avg_mid: number;
  bid: number;
  ask: number;
  volume: number;
  sample_count: number;
  health: number;
  source: string;
}

export interface ChartWindowResponse {
  status: string;
  track_kind: string;
  clock_mode: string;
  market: string;
  symbol: string;
  t0_ns: string;
  t1_ns: string;
  visible_cutoff_ns: string | null;
  total_rows_in_window: number;
  returned_buckets: number;
  query_ms: number;
  used_rollup: boolean;
  warning: string | null;
  points: ReplayBarPoint[];
  gap_segments: [string, string][];
}

export interface TradeKlineBar {
  open_ts_ns: string;
  close_ts_ns: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  buy_volume: number;
  sell_volume: number;
  buy_notional: number;
  sell_notional: number;
  vwap: number;
  trade_count: number;
  is_forming: boolean;
  late_revision: boolean;
  bar_status: string;
  health: number;
  source: string;
}

export interface TradeKlinesResponse {
  status: string;
  track_kind: string;
  clock_mode: string;
  market: string;
  symbol: string;
  interval_ns: string;
  t0_ns: string;
  t1_ns: string;
  visible_cutoff_ns: string | null;
  total_trades_in_window: number;
  total_volume: number;
  returned_bars: number;
  query_ms: number;
  warning: string | null;
  bars: TradeKlineBar[];
}

export interface BigTradeRecord {
  agg_trade_id: string;
  ts_ns: string;
  exch_ts_ns: string;
  price: number;
  qty: number;
  notional_usdt: number;
  buyer_is_maker: boolean;
  source: string;
}

export interface TradeAnalyticsResponse {
  status: string;
  clock_mode: string;
  market: string;
  symbol: string;
  visible_cutoff_ns: string | null;
  total_trades: number;
  total_volume: number;
  total_buy_notional: number;
  total_sell_notional: number;
  net_taker_notional: number;
  large_100k_count: number;
  large_500k_count: number;
  large_1m_count: number;
  big_trades: BigTradeRecord[];
  top_trades: BigTradeRecord[];
}

export interface LiquidationRecord {
  market: string;
  symbol: string;
  ts_ns: string;
  exch_ts_ns: string;
  side: string;
  price: number;
  avg_price: number;
  orig_qty: number;
  filled_qty: number;
  notional_usdt: number;
  source: string;
}

export interface LiquidationsResponse {
  status: string;
  clock_mode: string;
  market: string;
  symbol: string | null;
  visible_cutoff_ns: string | null;
  total_observed: number;
  total_notional_usdt: number;
  symbols_observed: string[];
  records: LiquidationRecord[];
}

export interface L2FrameRecord {
  ts_ns: string;
  exch_ts_ns: string | null;
  update_id: string;
  best_bid: number;
  best_ask: number;
  mid: number;
  spread: number;
  imb5: number;
  imb10: number;
  bids: [number, number][];
  asks: [number, number][];
  health: number;
  source: string;
  source_chunk_id: string;
}

export interface L2FramesResponse {
  status: string;
  clock_mode: string;
  market: string;
  symbol: string;
  t0_ns: string;
  t1_ns: string;
  visible_cutoff_ns: string | null;
  total_frames_in_window: number;
  missing_exchange_ts_count?: number;
  returned_frames: number;
  query_ms: number;
  warning: string | null;
  frames: L2FrameRecord[];
}

export interface L2AsOfResponse {
  status: string;
  clock_mode: string;
  market: string;
  symbol: string;
  cursor_ts_ns: string;
  max_age_ns: string;
  age_ns: string | null;
  stale: boolean;
  frame: L2FrameRecord | null;
  available_window_min_ns: string | null;
  available_window_max_ns: string | null;
  total_frames_for_symbol: number;
  missing_exchange_ts_count?: number;
  message: string | null;
}

export interface RecentTradeRecord {
  agg_trade_id: string;
  ts_ns: string;
  exch_ts_ns: string;
  price: number;
  qty: number;
  buyer_is_maker: boolean;
  source: string;
}

export interface RecentTradesResponse {
  status: string;
  clock_mode: string;
  market: string;
  symbol: string;
  visible_cutoff_ns: string | null;
  trades: RecentTradeRecord[];
}

export interface BackgroundTaskSnapshot {
  id: string;
  provider: string;
  provider_job_id: string | null;
  operation: string;
  scope: string;
  sequence: number;
  stage: string;
  state: string;
  completed: number;
  total: number | null;
  unit: string;
  started_at_ms: number;
  updated_at_ms: number;
  error: string | null;
  result_ref: Record<string, unknown> | null;
  cancel_capability: string;
}

export interface DownloadPlanPreview {
  mode: "manual" | "smart_backfill";
  as_of_now_utc: string;
  market: "spot" | "usdm";
  symbol: string;
  streams: string[];
  include_baseline: boolean;
  start_utc_ns: string;
  end_utc_ns: string;
  revision_id: string | null;
  offline: boolean;
  request_arguments: Record<string, unknown>;
  estimate_response: Record<string, unknown> | null;
  plan_digest: string;
  summary_text: string;
  error: string | null;
  error_detail?: string | null;
  download_chunks?: number | null;
  total_job_items?: number | null;
  already_cached_chunks?: number | null;
  estimated_download_bytes?: number | null;
  estimated_raw_bytes?: number | null;
  estimated_catalog_bytes?: number | null;
  unknown_size_manifest_count?: number | null;
  partial_coverage?: boolean;
  pending_omitted_count?: number | null;
  gap_count?: number | null;
  warmup_note?: string | null;
}

export interface SuiteCatalogEntry {
  id: string;
  runner: string;
  data_origin: string;
  description: string;
  command_hint: string;
}

export interface SemanticCheckItem {
  name: string;
  passed: boolean;
  detail: string;
}

export interface LatencyStats {
  n: number;
  percentile_method: string;
  cold_first_ms: number;
  p50_ms: number;
  p95_ms: number;
  max_ms: number;
  raw_samples_ms: number[];
}

export interface BenchmarkReport {
  run_id: string;
  suite: string;
  data_origin: string;
  generator_seed: number | null;
  generator_distribution: string | null;
  isolation_dir: string;
  readonly_input: string | null;
  total_rows: number;
  cold_build_ms: number;
  throughput_mb_per_s: number | null;
  query_stats: LatencyStats;
  semantic_verified: boolean;
  semantic_checks: SemanticCheckItem[];
  within_budget: boolean;
  budget_note: string;
  environment: {
    os: string;
    arch: string;
    cpu_threads: number;
    build_profile: string;
    git_commit: string | null;
  };
}

export interface AlignedToolEntry {
  tool: string;
  description: string;
  server: "recorder" | "research";
  page: PageId | string;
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

export function formatNsTimestamp(nsStr: string | null | undefined, tz: TimezoneMode): string {
  if (!nsStr || nsStr === "0") return "—";
  try {
    const ns = BigInt(nsStr);
    const ms = Number(ns / 1_000_000n);
    const subMs = Number((ns % 1_000_000n) / 1_000n);
    const d = new Date(ms);
    if (Number.isNaN(d.getTime())) return nsStr;
    if (tz === "UTC") {
      return `${d.toISOString().replace("T", " ").replace("Z", "")}.${String(Math.abs(subMs)).padStart(3, "0")} UTC`;
    }
    const pad = (n: number, w = 2) => String(n).padStart(w, "0");
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)} 本地`;
  } catch {
    return String(nsStr);
  }
}

export function formatNsShortTime(nsStr: string | null | undefined, tz: TimezoneMode): string {
  if (!nsStr || nsStr === "0") return "—";
  try {
    const ns = BigInt(nsStr);
    const ms = Number(ns / 1_000_000n);
    const d = new Date(ms);
    if (Number.isNaN(d.getTime())) return nsStr;
    const pad = (n: number, w = 2) => String(n).padStart(w, "0");
    if (tz === "UTC") {
      return `${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}:${pad(d.getUTCSeconds())}`;
    }
    return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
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

export type WorkbenchPage = "market" | "data" | "research" | "runs" | "settings";
export type MarketMode = "browse" | "replay";
export type WindowPreset = "15m" | "1h" | "4h" | "1d" | "all" | "custom";
export type KlineIntervalSecs = 60 | 300 | 900 | 3600;

export interface TimelineResponse {
  status: string;
  track: string;
  clock_mode: string;
  market: string;
  symbol: string;
  total_steps: number;
  min_ts_ns: string | null;
  max_ts_ns: string | null;
  resolved_step_index: number | null;
  resolved_ts_ns: string | null;
  gap_timestamps_ns: string[];
  sample_timestamps_ns: string[];
  query_ms: number;
}

export interface SymbolSpecResponse {
  market: string;
  symbol: string;
  tick_size: string;
  step_size: string;
  price_precision: number;
  qty_precision: number;
  source: "frozen_spec" | "known_exchange_spec" | "inferred_from_data" | "default" | string;
}

export interface MarketSnapshotResponse {
  status: string;
  clock_mode: string;
  market: string;
  symbol: string;
  visible_cutoff_ns: string | null;
  klines: TradeKlinesResponse;
  quotes: ChartWindowResponse;
  analytics: TradeAnalyticsResponse;
  recent_trades: RecentTradesResponse;
  l2_as_of: L2AsOfResponse;
  liquidations: LiquidationsResponse;
  query_ms: number;
}

export interface UiErrorAction {
  label: string;
  actionId: string;
}

export interface UiError {
  code: string;
  summary: string;
  detail: string;
  actions?: UiErrorAction[];
}

export interface RecentDirectoryEntry {
  path: string;
  label: string;
  lastOpenedAt: number;
}

export interface PerDirectoryPreference {
  market: string;
  symbol: string;
  windowPreset: WindowPreset;
  windowStartNs: string | null;
  windowEndNs: string | null;
  intervalSecs: KlineIntervalSecs;
}

export function formatUsdt(v: number): string {
  if (!Number.isFinite(v)) return "—";
  const abs = Math.abs(v);
  if (abs >= 1e9) return `${(v / 1e9).toFixed(2)}B USDT`;
  if (abs >= 1e6) return `${(v / 1e6).toFixed(2)}M USDT`;
  if (abs >= 1e4) return `${(v / 1e4).toFixed(2)}万 USDT`;
  return `${v.toFixed(2)} USDT`;
}
