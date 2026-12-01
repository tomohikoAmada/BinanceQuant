import capabilitiesJson from "./generated/capabilities.json";
import type {
  AlignedCapabilityManifest,
  BenchmarkReport,
  ChartWindowResponse,
  ClockMode,
  DataRootInspection,
  ExportedFileSummary,
  IndexImportSummary,
  IndexInventory,
  L2FrameRecord,
  L2FramesResponse,
  RecentTradeRecord,
  RecentTradesResponse,
  ReplayBarPoint,
  ResearchWorkspaceInspection,
  SuiteCatalogEntry,
  ToolchainDiagnostics,
  TradeKlineBar,
  TradeKlinesResponse,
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

export async function pickFilesDialog(title: string, defaultPath?: string): Promise<string[]> {
  if (!isTauriRuntime()) {
    return [];
  }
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

// ---------------------------------------------------------------------------
// Browser-mode read-only local real-file store (STRICTLY zero synthetic data!)
// Used ONLY when the user explicitly imports real local JSONL/CSV files in browser mode.
// ---------------------------------------------------------------------------
interface BrowserQuoteRow {
  market: string;
  symbol: string;
  ts_ns: bigint;
  exch_ts_ns: bigint;
  bid: number;
  ask: number;
  mid: number;
  health: number;
  source: string;
}

interface BrowserTradeRow {
  market: string;
  symbol: string;
  agg_trade_id: string;
  ts_ns: bigint;
  exch_ts_ns: bigint;
  price: number;
  qty: number;
  buyer_is_maker: boolean;
  health: number;
  source: string;
}

const browserStore = {
  files: [] as ExportedFileSummary[],
  quotes: [] as BrowserQuoteRow[],
  tradesByKey: new Map<string, BrowserTradeRow>(),
  l2Frames: [] as (L2FrameRecord & { market: string; symbol: string; ts_big: bigint; exch_big: bigint })[],
};

function normMarket(raw: string | undefined, fallback = "USD_M"): string {
  const s = (raw ?? "").trim().toLowerCase();
  if (!s) return fallback;
  if (["um_perpetual", "usdm", "usd_m", "usd-m", "futures_usdm", "um"].includes(s)) return "USD_M";
  if (["cm_perpetual", "coinm", "coin_m", "coin-m", "futures_coinm", "cm"].includes(s)) return "COIN_M";
  if (s === "spot") return "SPOT";
  return s.toUpperCase();
}

function parseBigIntSafe(v: unknown): bigint | null {
  if (typeof v === "bigint") return v;
  if (typeof v === "number" && Number.isFinite(v)) return BigInt(Math.trunc(v));
  if (typeof v === "string" && /^-?\d+$/.test(v.trim())) return BigInt(v.trim());
  return null;
}

function parseNumSafe(v: unknown): number | null {
  if (typeof v === "number" && Number.isFinite(v)) return v;
  if (typeof v === "string") {
    const n = Number(v.trim());
    return Number.isFinite(n) ? n : null;
  }
  return null;
}

function parseLevelsJs(v: unknown): [number, number][] {
  if (!Array.isArray(v)) return [];
  const out: [number, number][] = [];
  for (const pair of v) {
    if (Array.isArray(pair) && pair.length >= 2) {
      const p = parseNumSafe(pair[0]);
      const q = parseNumSafe(pair[1]);
      if (p !== null && q !== null) out.push([p, q]);
    }
  }
  return out;
}

function calcImb(bids: [number, number][], asks: [number, number][], k: number): number {
  const b = bids.slice(0, k).reduce((acc, x) => acc + x[1], 0);
  const a = asks.slice(0, k).reduce((acc, x) => acc + x[1], 0);
  return b + a > 0 ? (b - a) / (b + a) : 0;
}

export async function importLocalBrowserFiles(fileList: FileList | File[], append = false): Promise<IndexImportSummary> {
  const t0 = performance.now();
  if (!append) {
    browserStore.files = [];
    browserStore.quotes = [];
    browserStore.tradesByKey.clear();
    browserStore.l2Frames = [];
  }
  const files = Array.from(fileList);
  let quotesInserted = 0;
  let tradesInserted = 0;
  let tradesDeduped = 0;
  let l2Inserted = 0;

  for (const file of files) {
    const text = await file.text();
    const lines = text.split(/\r?\n/);
    const layers = new Set<string>();
    let detectedMarket: string | null = null;
    let detectedSymbol: string | null = null;
    const fallbackMkt = file.name.toLowerCase().includes("spot") ? "SPOT" : "USD_M";
    let rowCount = 0;

    for (const rawLine of lines) {
      const line = rawLine.trim();
      if (!line || !line.startsWith("{")) continue;
      let obj: Record<string, unknown>;
      try {
        obj = JSON.parse(line) as Record<string, unknown>;
      } catch {
        continue;
      }
      rowCount += 1;
      const mkt = normMarket(typeof obj.market === "string" ? obj.market : undefined, fallbackMkt);
      const sym = (typeof obj.symbol === "string" && obj.symbol.trim() ? obj.symbol.trim().toUpperCase() : "BTCUSDT");
      detectedMarket ??= mkt;
      detectedSymbol ??= sym;
      const src = typeof obj.source === "string" && obj.source.trim() ? obj.source.trim() : "recorder";
      const recType = String(obj.record_type ?? obj.event_type ?? "");
      const stateStr = String(obj.state ?? "SYNCHRONIZED").toUpperCase();
      const health = ["LIVE", "SYNCHRONIZED", "HEALTHY", "OK", ""].includes(stateStr) ? 1 : 0;

      if ((obj.bids && obj.asks) || recType === "OrderBookSnapshotEvent") {
        const ts = parseBigIntSafe(obj.receive_time_utc_ns ?? obj.ts_recv_ns ?? obj.ts_ns);
        const bids = parseLevelsJs(obj.bids);
        const asks = parseLevelsJs(obj.asks);
        if (ts === null || !bids.length || !asks.length) continue;
        const exchTs = parseBigIntSafe(obj.event_time_utc_ns ?? obj.ts_event_ns) ?? ts;
        const bestBid = bids[0][0];
        const bestAsk = asks[0][0];
        const mid = parseNumSafe(obj.mid_price ?? obj.mid) ?? 0.5 * (bestBid + bestAsk);
        const spread = parseNumSafe(obj.spread) ?? Math.max(0, bestAsk - bestBid);
        const imb5 = parseNumSafe(obj.top_5_depth_imbalance) ?? calcImb(bids, asks, 5);
        const imb10 = parseNumSafe(obj.top_10_depth_imbalance) ?? calcImb(bids, asks, 10);
        browserStore.l2Frames.push({
          market: mkt,
          symbol: sym,
          ts_big: ts,
          exch_big: exchTs,
          ts_ns: ts.toString(),
          exch_ts_ns: exchTs.toString(),
          update_id: String(obj.update_id ?? obj.last_update_id ?? "0"),
          best_bid: bestBid,
          best_ask: bestAsk,
          mid,
          spread,
          imb5,
          imb10,
          bids,
          asks,
          health,
          source: src,
          source_chunk_id: String(obj.source_chunk_id ?? ""),
        });
        browserStore.quotes.push({ market: mkt, symbol: sym, ts_ns: ts, exch_ts_ns: exchTs, bid: bestBid, ask: bestAsk, mid, health, source: src });
        l2Inserted += 1;
        quotesInserted += 1;
        layers.add("l2_orderbook");
        layers.add("bbo_quotes");
      } else if (recType === "agg_trade" || recType === "AggTradeEvent" || obj.agg_trade_id !== undefined) {
        const ts = parseBigIntSafe(obj.receive_time_utc_ns ?? obj.ts_recv_ns ?? obj.trade_time_utc_ns ?? obj.ts_event_ns);
        const price = parseNumSafe(obj.price);
        const qty = parseNumSafe(obj.quantity ?? obj.qty);
        if (ts === null || price === null || qty === null) continue;
        const exchTs = parseBigIntSafe(obj.trade_time_utc_ns ?? obj.ts_event_ns) ?? ts;
        const aggId = String(obj.agg_trade_id ?? `${ts}_${rowCount}`);
        const dedupKey = `${mkt}|${sym}|${aggId}`;
        if (browserStore.tradesByKey.has(dedupKey)) {
          tradesDeduped += 1;
        } else {
          browserStore.tradesByKey.set(dedupKey, {
            market: mkt,
            symbol: sym,
            agg_trade_id: aggId,
            ts_ns: ts,
            exch_ts_ns: exchTs,
            price,
            qty,
            buyer_is_maker: Boolean(obj.buyer_is_maker ?? obj.is_buyer_maker ?? false),
            health,
            source: src,
          });
          tradesInserted += 1;
        }
        layers.add("trades");
        layers.add("trade_klines");
      } else if (recType === "BookTickerEvent" || (obj.best_bid !== undefined && obj.best_ask !== undefined)) {
        const ts = parseBigIntSafe(obj.receive_time_utc_ns ?? obj.ts_recv_ns ?? obj.ts_ns);
        const bid = parseNumSafe(obj.best_bid ?? obj.bid_price);
        const ask = parseNumSafe(obj.best_ask ?? obj.ask_price);
        if (ts === null || bid === null || ask === null) continue;
        const exchTs = parseBigIntSafe(obj.event_time_utc_ns ?? obj.ts_event_ns) ?? ts;
        const mid = parseNumSafe(obj.mid_price ?? obj.mid) ?? 0.5 * (bid + ask);
        browserStore.quotes.push({ market: mkt, symbol: sym, ts_ns: ts, exch_ts_ns: exchTs, bid, ask, mid, health, source: src });
        quotesInserted += 1;
        layers.add("bbo_quotes");
      }
    }

    browserStore.files.push({
      file_path: file.name,
      file_name: file.name,
      format: file.name.endsWith(".csv") ? "csv" : "jsonl",
      size_bytes: file.size,
      sha256: "browser-file-api",
      available_layers: Array.from(layers),
      market: detectedMarket,
      symbol: detectedSymbol,
      row_count_estimate: rowCount,
    });
  }

  browserStore.quotes.sort((a, b) => (a.ts_ns < b.ts_ns ? -1 : a.ts_ns > b.ts_ns ? 1 : 0));
  browserStore.l2Frames.sort((a, b) => (a.ts_big < b.ts_big ? -1 : a.ts_big > b.ts_big ? 1 : 0));

  const mkts = Array.from(new Set([...browserStore.quotes.map((q) => q.market), ...Array.from(browserStore.tradesByKey.values()).map((t) => t.market)])).sort();
  const syms = Array.from(new Set([...browserStore.quotes.map((q) => q.symbol), ...Array.from(browserStore.tradesByKey.values()).map((t) => t.symbol)])).sort();

  return {
    status: "OK",
    index_path: "browser://in-memory-real-file-index",
    schema_version: "2",
    files_imported: files.map((f) => f.name),
    quotes_inserted: quotesInserted,
    trades_inserted: tradesInserted,
    trades_deduplicated: tradesDeduped,
    l2_frames_inserted: l2Inserted,
    markets: mkts,
    symbols: syms,
    elapsed_ms: performance.now() - t0,
  };
}

export async function getInitialConfig(): Promise<WorkbenchConfig> {
  if (isTauriRuntime()) {
    return tauriInvoke<WorkbenchConfig>("get_initial_config");
  }
  return {
    default_data_root: "",
    default_workspace_root: "",
    default_recorder_bin: "binance-data-mcp",
    default_python_bin: "python3",
    default_research_script: "scripts/bq_research_mcp.py",
    python_resolved_from: "browser_unconnected",
    recorder_resolved_from: "browser_unconnected",
    app_cache_dir: "browser://none",
    benchmarks_dir: "browser://none",
    platform: "browser-readonly",
  };
}

export async function diagnoseToolchain(
  pythonBin?: string,
  recorderBin?: string,
  researchScript?: string,
): Promise<ToolchainDiagnostics> {
  if (isTauriRuntime()) {
    return tauriInvoke<ToolchainDiagnostics>("diagnose_toolchain", {
      pythonBin: pythonBin ?? null,
      recorderBin: recorderBin ?? null,
      researchScript: researchScript ?? null,
    });
  }
  return {
    ok: false,
    platform: "browser-readonly",
    items: [
      {
        name: "桌面运行时",
        ok: false,
        resolved_path: "browser",
        resolved_from: "web",
        detail: "当前运行在纯浏览器只读模式，未连接桌面 Tauri 后端与本地 MCP 进程。",
        remediation: "如需浏览本地 Recorder 目录或调用 MCP，请启动 Tauri 桌面端；在浏览器中可直接点击“导入本地真实文件”加载导出的 JSONL。",
      },
    ],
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
  // Strictly honest empty/unconnected state — NEVER fabricate verified=2 or synthetic partitions!
  return {
    status: browserStore.files.length > 0 ? "OK" : "EMPTY",
    root_path: path || "（纯浏览器模式：未挂载本地目录）",
    recorder_root: "",
    source_kind: browserStore.files.length > 0 ? "browser_local_files" : "browser_unconnected",
    revision_id: null,
    manifest_sha256: null,
    manifest_sha_verified: false,
    markets: Array.from(new Set(browserStore.files.map((f) => f.market).filter(Boolean) as string[])),
    symbols: Array.from(new Set(browserStore.files.map((f) => f.symbol).filter(Boolean) as string[])),
    streams: [],
    partitions_total: 0,
    indexed_chunks_total: 0,
    locally_cached_raw_total: 0,
    verified_chunks_total: 0,
    decoded_chunks_total: 0,
    book_bridgeable_chunks_total: 0,
    missing_chunks_total: 0,
    corrupted_chunks_total: 0,
    unknown_digest_chunks_total: 0,
    partial_files_ignored: 0,
    disk_usage: { recorder_bytes: 0, vision_bytes: 0, rest_cache_bytes: 0, results_bytes: 0, jobs_bytes: 0, partial_files_count: 0 },
    partitions: [],
    chunks_sample: [],
    exported_files: browserStore.files,
    remote_paths_blocked_offline: 0,
    next_action:
      browserStore.files.length > 0
        ? `已通过浏览器导入 ${browserStore.files.length} 个本地真实行情文件，可切换到“行情回放”查看。`
        : "当前为纯浏览器模式（无伪造预览数据）。请启动桌面端打开本地行情目录，或点击“导入导出文件”选择真实 JSONL 文件。",
  };
}

export async function inspectResearchWorkspace(path: string): Promise<ResearchWorkspaceInspection> {
  if (isTauriRuntime()) {
    return tauriInvoke<ResearchWorkspaceInspection>("inspect_research_workspace", { path });
  }
  return {
    status: "EMPTY",
    workspace_root: path || "（未连接本地研究目录）",
    experiments_root: "",
    active_experiment_id: null,
    active_revision: 0,
    datasets_count: 0,
    experiments_count: 0,
    models_count: 0,
    runs_count: 0,
    jobs_count: 0,
    interrupted_jobs_count: 0,
    legacy_index_warning: null,
    datasets: [],
    experiments: [],
    runs: [],
    jobs: [],
  };
}

export async function importRealFilesToIndex(params: {
  dataRoot: string;
  revisionId: string | null;
  filePaths: string[];
  marketOverride?: string | null;
  symbolOverride?: string | null;
  appendExisting?: boolean;
}): Promise<IndexImportSummary> {
  if (!isTauriRuntime()) {
    throw new Error("桌面路径导入仅在 Tauri 运行时可用，浏览器请使用文件选择器导入。");
  }
  return tauriInvoke<IndexImportSummary>("import_real_files_to_index", {
    dataRoot: params.dataRoot,
    revisionId: params.revisionId,
    filePaths: params.filePaths,
    marketOverride: params.marketOverride ?? null,
    symbolOverride: params.symbolOverride ?? null,
    appendExisting: params.appendExisting ?? false,
  });
}

export async function inspectIndexInventory(dataRoot: string, revisionId: string | null): Promise<IndexInventory> {
  if (isTauriRuntime()) {
    return tauriInvoke<IndexInventory>("inspect_index_inventory", { dataRoot, revisionId });
  }
  const allTs: bigint[] = [
    ...browserStore.quotes.map((q) => q.ts_ns),
    ...Array.from(browserStore.tradesByKey.values()).map((t) => t.ts_ns),
  ];
  let minTs: bigint | null = null;
  let maxTs: bigint | null = null;
  for (const t of allTs) {
    if (minTs === null || t < minTs) minTs = t;
    if (maxTs === null || t > maxTs) maxTs = t;
  }
  const mkts = Array.from(new Set([...browserStore.quotes.map((q) => q.market), ...Array.from(browserStore.tradesByKey.values()).map((t) => t.market)])).sort();
  const syms = Array.from(new Set([...browserStore.quotes.map((q) => q.symbol), ...Array.from(browserStore.tradesByKey.values()).map((t) => t.symbol)])).sort();
  const total = browserStore.quotes.length + browserStore.tradesByKey.size + browserStore.l2Frames.length;
  return {
    status: total > 0 ? "OK" : "EMPTY",
    index_path: "browser://in-memory-real-file-index",
    schema_version: "2",
    markets: mkts,
    symbols: syms,
    quotes_count: browserStore.quotes.length,
    trades_count: browserStore.tradesByKey.size,
    l2_frames_count: browserStore.l2Frames.length,
    min_ts_ns: minTs ? minTs.toString() : null,
    max_ts_ns: maxTs ? maxTs.toString() : null,
    warning: null,
  };
}

export async function queryChartWindow(params: {
  dataRoot: string;
  revisionId: string | null;
  market: string;
  symbol: string;
  startNs?: string | null;
  endNs?: string | null;
  maxBuckets?: number;
  clockMode: ClockMode;
  visibleCutoffNs?: string | null;
}): Promise<ChartWindowResponse> {
  if (isTauriRuntime()) {
    return tauriInvoke<ChartWindowResponse>("query_chart_window", {
      dataRoot: params.dataRoot,
      revisionId: params.revisionId,
      market: params.market,
      symbol: params.symbol,
      startNs: params.startNs ?? null,
      endNs: params.endNs ?? null,
      maxBuckets: params.maxBuckets ?? 480,
      clockMode: params.clockMode,
      visibleCutoffNs: params.visibleCutoffNs ?? null,
    });
  }
  const t0 = performance.now();
  const mkt = normMarket(params.market);
  const sym = params.symbol.trim().toUpperCase();
  const sBig = parseBigIntSafe(params.startNs);
  const eBig = parseBigIntSafe(params.endNs);
  const cutBig = parseBigIntSafe(params.visibleCutoffNs);
  const getTs = (q: BrowserQuoteRow) => (params.clockMode === "exchange_diagnostic" ? q.exch_ts_ns : q.ts_ns);

  const filtered = browserStore.quotes
    .filter((q) => {
      if (q.market !== mkt || q.symbol !== sym) return false;
      const ts = getTs(q);
      if (sBig !== null && ts < sBig) return false;
      if (eBig !== null && ts >= eBig) return false;
      if (cutBig !== null && ts > cutBig) return false;
      return true;
    })
    .sort((a, b) => {
      const ta = getTs(a);
      const tb = getTs(b);
      return ta < tb ? -1 : ta > tb ? 1 : 0;
    });

  if (!filtered.length) {
    return {
      status: "EMPTY",
      track_kind: "quote_mid",
      clock_mode: params.clockMode,
      market: mkt,
      symbol: sym,
      t0_ns: "0",
      t1_ns: "0",
      visible_cutoff_ns: params.visibleCutoffNs ?? null,
      total_rows_in_window: 0,
      returned_buckets: 0,
      query_ms: performance.now() - t0,
      used_rollup: false,
      warning: null,
      points: [],
      gap_segments: [],
    };
  }
  const lo = getTs(filtered[0]);
  const hi = getTs(filtered[filtered.length - 1]);
  const maxB = Math.max(32, Math.min(2400, params.maxBuckets ?? 480));
  const span = hi > lo ? hi - lo : 1n;
  const bktNs = span / BigInt(maxB) > 0n ? span / BigInt(maxB) : 1n;

  const buckets = new Map<bigint, BrowserQuoteRow[]>();
  for (const row of filtered) {
    const k = (getTs(row) - lo) / bktNs;
    const arr = buckets.get(k);
    if (arr) arr.push(row);
    else buckets.set(k, [row]);
  }
  const points: ReplayBarPoint[] = [];
  const gaps: [string, string][] = [];
  let inGap: string | null = null;
  for (const [, arr] of Array.from(buckets.entries()).sort((a, b) => (a[0] < b[0] ? -1 : 1))) {
    const first = arr[0];
    const last = arr[arr.length - 1];
    let low = Infinity;
    let high = -Infinity;
    let sumBid = 0;
    let sumAsk = 0;
    let sumMid = 0;
    let minHealth = 1;
    for (const r of arr) {
      if (r.mid < low) low = r.mid;
      if (r.mid > high) high = r.mid;
      sumBid += r.bid;
      sumAsk += r.ask;
      sumMid += r.mid;
      if (r.health < minHealth) minHealth = r.health;
    }
    const tsFirst = getTs(first);
    const tsLast = getTs(last);
    const pt: ReplayBarPoint = {
      ts_ns: tsFirst.toString(),
      last_ts_ns: tsLast.toString(),
      ts_rel_s: Number(tsFirst - lo) / 1e9,
      open: first.mid,
      high,
      low,
      close: last.mid,
      avg_mid: sumMid / arr.length,
      bid: sumBid / arr.length,
      ask: sumAsk / arr.length,
      volume: 0,
      sample_count: arr.length,
      health: minHealth,
      source: first.source,
    };
    if (pt.health === 0 && !inGap) inGap = pt.ts_ns;
    else if (pt.health === 1 && inGap) {
      gaps.push([inGap, pt.ts_ns]);
      inGap = null;
    }
    points.push(pt);
  }
  if (inGap && points.length) gaps.push([inGap, points[points.length - 1].last_ts_ns]);

  return {
    status: "OK",
    track_kind: "quote_mid",
    clock_mode: params.clockMode,
    market: mkt,
    symbol: sym,
    t0_ns: lo.toString(),
    t1_ns: hi.toString(),
    visible_cutoff_ns: params.visibleCutoffNs ?? null,
    total_rows_in_window: filtered.length,
    returned_buckets: points.length,
    query_ms: performance.now() - t0,
    used_rollup: false,
    warning: null,
    points,
    gap_segments: gaps,
  };
}

export async function queryTradeKlines(params: {
  dataRoot: string;
  revisionId: string | null;
  market: string;
  symbol: string;
  intervalNs?: string;
  startNs?: string | null;
  endNs?: string | null;
  clockMode: ClockMode;
  visibleCutoffNs?: string | null;
}): Promise<TradeKlinesResponse> {
  if (isTauriRuntime()) {
    return tauriInvoke<TradeKlinesResponse>("query_trade_klines", {
      dataRoot: params.dataRoot,
      revisionId: params.revisionId,
      market: params.market,
      symbol: params.symbol,
      intervalNs: params.intervalNs ?? "60000000000",
      startNs: params.startNs ?? null,
      endNs: params.endNs ?? null,
      clockMode: params.clockMode,
      visibleCutoffNs: params.visibleCutoffNs ?? null,
    });
  }
  const t0 = performance.now();
  const mkt = normMarket(params.market);
  const sym = params.symbol.trim().toUpperCase();
  const barNs = parseBigIntSafe(params.intervalNs) ?? 60_000_000_000n;
  const sBig = parseBigIntSafe(params.startNs);
  const eBig = parseBigIntSafe(params.endNs);
  const cutBig = parseBigIntSafe(params.visibleCutoffNs);
  const getTs = (t: BrowserTradeRow) => (params.clockMode === "exchange_diagnostic" ? t.exch_ts_ns : t.ts_ns);

  const trades = Array.from(browserStore.tradesByKey.values())
    .filter((tr) => {
      if (tr.market !== mkt || tr.symbol !== sym) return false;
      const ts = getTs(tr);
      if (sBig !== null && ts < sBig) return false;
      if (eBig !== null && ts >= eBig) return false;
      if (cutBig !== null && ts > cutBig) return false;
      return true;
    })
    .sort((a, b) => {
      const ta = getTs(a);
      const tb = getTs(b);
      if (ta !== tb) return ta < tb ? -1 : 1;
      return a.agg_trade_id.localeCompare(b.agg_trade_id);
    });

  const byBar = new Map<bigint, TradeKlineBar>();
  let totalVol = 0;
  for (const tr of trades) {
    const ts = getTs(tr);
    const openTs = (ts / barNs) * barNs;
    const closeTs = openTs + barNs;
    totalVol += tr.qty;
    const bv = tr.buyer_is_maker ? 0 : tr.qty;
    const sv = tr.buyer_is_maker ? tr.qty : 0;
    const cur = byBar.get(openTs);
    if (!cur) {
      byBar.set(openTs, {
        open_ts_ns: openTs.toString(),
        close_ts_ns: closeTs.toString(),
        open: tr.price,
        high: tr.price,
        low: tr.price,
        close: tr.price,
        volume: tr.qty,
        buy_volume: bv,
        sell_volume: sv,
        trade_count: 1,
        is_forming: cutBig !== null ? closeTs > cutBig + 1n : false,
        health: tr.health,
        source: tr.source,
      });
    } else {
      if (tr.price > cur.high) cur.high = tr.price;
      if (tr.price < cur.low) cur.low = tr.price;
      cur.close = tr.price;
      cur.volume += tr.qty;
      cur.buy_volume += bv;
      cur.sell_volume += sv;
      cur.trade_count += 1;
      if (tr.health < cur.health) cur.health = tr.health;
    }
  }
  const bars = Array.from(byBar.entries())
    .sort((a, b) => (a[0] < b[0] ? -1 : 1))
    .map(([, b]) => b);

  return {
    status: bars.length ? "OK" : "EMPTY",
    track_kind: "trade_klines",
    clock_mode: params.clockMode,
    market: mkt,
    symbol: sym,
    interval_ns: barNs.toString(),
    t0_ns: trades.length ? getTs(trades[0]).toString() : "0",
    t1_ns: trades.length ? getTs(trades[trades.length - 1]).toString() : "0",
    visible_cutoff_ns: params.visibleCutoffNs ?? null,
    total_trades_in_window: trades.length,
    total_volume: totalVol,
    returned_bars: bars.length,
    query_ms: performance.now() - t0,
    warning: null,
    bars,
  };
}

export async function queryL2Frames(params: {
  dataRoot: string;
  revisionId: string | null;
  market: string;
  symbol: string;
  startNs?: string | null;
  endNs?: string | null;
  clockMode: ClockMode;
  visibleCutoffNs?: string | null;
  limit?: number;
}): Promise<L2FramesResponse> {
  if (isTauriRuntime()) {
    return tauriInvoke<L2FramesResponse>("query_l2_frames", {
      dataRoot: params.dataRoot,
      revisionId: params.revisionId,
      market: params.market,
      symbol: params.symbol,
      startNs: params.startNs ?? null,
      endNs: params.endNs ?? null,
      clockMode: params.clockMode,
      visibleCutoffNs: params.visibleCutoffNs ?? null,
      limit: params.limit ?? 500,
    });
  }
  const t0 = performance.now();
  const mkt = normMarket(params.market);
  const sym = params.symbol.trim().toUpperCase();
  const sBig = parseBigIntSafe(params.startNs);
  const eBig = parseBigIntSafe(params.endNs);
  const cutBig = parseBigIntSafe(params.visibleCutoffNs);
  const getTs = (f: (typeof browserStore.l2Frames)[number]) =>
    params.clockMode === "exchange_diagnostic" ? f.exch_big : f.ts_big;

  const filtered = browserStore.l2Frames
    .filter((f) => {
      if (f.market !== mkt || f.symbol !== sym) return false;
      const ts = getTs(f);
      if (sBig !== null && ts < sBig) return false;
      if (eBig !== null && ts >= eBig) return false;
      if (cutBig !== null && ts > cutBig) return false;
      return true;
    })
    .sort((a, b) => {
      const ta = getTs(a);
      const tb = getTs(b);
      return ta < tb ? -1 : ta > tb ? 1 : 0;
    });
  const sliced = filtered.slice(0, params.limit ?? 500);

  return {
    status: sliced.length ? "OK" : "EMPTY",
    clock_mode: params.clockMode,
    market: mkt,
    symbol: sym,
    t0_ns: filtered.length ? getTs(filtered[0]).toString() : "0",
    t1_ns: filtered.length ? getTs(filtered[filtered.length - 1]).toString() : "0",
    visible_cutoff_ns: params.visibleCutoffNs ?? null,
    total_frames_in_window: filtered.length,
    returned_frames: sliced.length,
    query_ms: performance.now() - t0,
    warning: null,
    frames: sliced,
  };
}

export async function queryRecentTrades(params: {
  dataRoot: string;
  revisionId: string | null;
  market: string;
  symbol: string;
  clockMode: ClockMode;
  visibleCutoffNs?: string | null;
  limit?: number;
}): Promise<RecentTradesResponse> {
  if (isTauriRuntime()) {
    return tauriInvoke<RecentTradesResponse>("query_recent_trades", {
      dataRoot: params.dataRoot,
      revisionId: params.revisionId,
      market: params.market,
      symbol: params.symbol,
      clockMode: params.clockMode,
      visibleCutoffNs: params.visibleCutoffNs ?? null,
      limit: params.limit ?? 30,
    });
  }
  const mkt = normMarket(params.market);
  const sym = params.symbol.trim().toUpperCase();
  const cutBig = parseBigIntSafe(params.visibleCutoffNs);
  const getTs = (t: BrowserTradeRow) => (params.clockMode === "exchange_diagnostic" ? t.exch_ts_ns : t.ts_ns);

  const list: RecentTradeRecord[] = Array.from(browserStore.tradesByKey.values())
    .filter((t) => t.market === mkt && t.symbol === sym && (cutBig === null || getTs(t) <= cutBig))
    .sort((a, b) => {
      const ta = getTs(a);
      const tb = getTs(b);
      return ta > tb ? -1 : ta < tb ? 1 : 0;
    })
    .slice(0, params.limit ?? 30)
    .map((t) => ({
      agg_trade_id: t.agg_trade_id,
      ts_ns: t.ts_ns.toString(),
      exch_ts_ns: t.exch_ts_ns.toString(),
      price: t.price,
      qty: t.qty,
      buyer_is_maker: t.buyer_is_maker,
      source: t.source,
    }));

  return {
    status: list.length ? "OK" : "EMPTY",
    clock_mode: params.clockMode,
    market: mkt,
    symbol: sym,
    visible_cutoff_ns: params.visibleCutoffNs ?? null,
    trades: list,
  };
}

export async function listBenchmarkSuites(): Promise<SuiteCatalogEntry[]> {
  if (isTauriRuntime()) {
    return tauriInvoke<SuiteCatalogEntry[]>("list_benchmark_suites");
  }
  return [
    {
      id: "sqlite_index_1m_synthetic",
      runner: "workbench-bench",
      data_origin: "SYNTHETIC_BENCHMARK",
      description: "100 万行合成报价冷建索引 + 边界真值校验 + 25 次缩放窗口延迟（独立隔离目录，需桌面端或 CLI 运行）",
      command_hint: "cargo run --release --bin workbench-bench -- run sqlite_index_1m_synthetic --rows 1000000 --seed 20261201",
    },
    {
      id: "sqlite_index_real_jsonl",
      runner: "workbench-bench",
      data_origin: "REAL_FILE_READONLY",
      description: "只读读取真实 Recorder 导出 JSONL，校验前后 SHA-256 不变并测试查询延迟",
      command_hint: "cargo run --release --bin workbench-bench -- run sqlite_index_real_jsonl --input <real.jsonl>",
    },
    {
      id: "query_window_boundary_parity",
      runner: "workbench-bench",
      data_origin: "SYNTHETIC_BENCHMARK",
      description: "校验半开区间 [lo, hi) 与 100ms 聚合边界回退零偏差",
      command_hint: "cargo run --release --bin workbench-bench -- run query_window_boundary_parity",
    },
    {
      id: "chunk_sha256_throughput",
      runner: "workbench-bench",
      data_origin: "SYNTHETIC_BENCHMARK",
      description: "测试流式 SHA-256 校验吞吐（MB/s）与等长篡改拦截",
      command_hint: "cargo run --release --bin workbench-bench -- run chunk_sha256_throughput",
    },
  ];
}

export async function runIsolatedBenchmark(params: {
  suite: string;
  readonlyInput?: string | null;
  rowsOverride?: number | null;
  seedOverride?: number | null;
}): Promise<BenchmarkReport> {
  if (!isTauriRuntime()) {
    throw new Error("独立性能测试需在桌面端或命令行运行：cargo run --release --bin workbench-bench -- run " + params.suite);
  }
  return tauriInvoke<BenchmarkReport>("run_isolated_benchmark", {
    suite: params.suite,
    readonlyInput: params.readonlyInput ?? null,
    rowsOverride: params.rowsOverride ?? null,
    seedOverride: params.seedOverride ?? null,
  });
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
    throw new Error(`MCP 工具 “${params.toolName}” 需要在 Tauri 桌面端运行时调用本地 stdio 进程。`);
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
