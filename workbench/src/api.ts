import capabilitiesJson from "./generated/capabilities.json";
import type {
  AlignedCapabilityManifest,
  BackgroundTaskSnapshot,
  BenchmarkReport,
  BigTradeRecord,
  ChartWindowResponse,
  ClockMode,
  DataRootInspection,
  ExportedFileSummary,
  IndexImportSummary,
  IndexInventory,
  L2AsOfResponse,
  L2FrameRecord,
  L2FramesResponse,
  LiquidationRecord,
  LiquidationsResponse,
  RecentTradeRecord,
  RecentTradesResponse,
  ReplayBarPoint,
  ResearchWorkspaceInspection,
  SuiteCatalogEntry,
  ToolchainDiagnostics,
  TradeAnalyticsResponse,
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
// Lossless 64-bit integer JSON parser (prevents IEEE-754 80ns drift on ns timestamps!)
// Quotes bare integer JSON values with >= 16 digits BEFORE JSON.parse so BigInt stays exact to 1 ns.
// ---------------------------------------------------------------------------
export function parseJsonLineLossless(line: string): Record<string, unknown> {
  // Match `: 1794729600106411696` (outside quotes) and quote it as `"1794729600106411696"`
  const safe = line.replace(
    /("(?:[^"\\]|\\.)*"\s*:\s*)(-?\d{16,20})(?=\s*[,}\]])/g,
    '$1"$2"',
  );
  const parsed = JSON.parse(safe);
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("JSON line is not an object");
  }
  return parsed as Record<string, unknown>;
}

// ---------------------------------------------------------------------------
// Browser-mode read-only local real-file store (STRICTLY zero synthetic data,
// 100% aligned with Rust sqlite_index.rs idempotency & causal bucketing!)
// ---------------------------------------------------------------------------
interface BrowserQuoteRow {
  market: string;
  symbol: string;
  ts_ns: bigint;
  exch_ts_ns: bigint | null;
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

interface BrowserLiqRow extends LiquidationRecord {
  ts_big: bigint;
  exch_big: bigint;
}

const browserStore = {
  files: [] as ExportedFileSummary[],
  quotesByKey: new Map<string, BrowserQuoteRow>(),
  tradesByKey: new Map<string, BrowserTradeRow>(),
  l2ByKey: new Map<string, L2FrameRecord & { market: string; symbol: string; ts_big: bigint; exch_big: bigint | null }>(),
  liqsByKey: new Map<string, BrowserLiqRow>(),
};

const browserTasks = new Map<string, { snap: BackgroundTaskSnapshot; canceled: boolean }>();
let browserTaskSeq = 0;

function normMarket(raw: string | undefined, fallback = "UNKNOWN"): string {
  const s = (raw ?? "").trim().toLowerCase();
  if (!s) return fallback;
  if (["um_perpetual", "usdm", "usd_m", "usd-m", "futures_usdm", "um", "usd_m_perpetual"].includes(s)) return "USD_M";
  if (["cm_perpetual", "coinm", "coin_m", "coin-m", "futures_coinm", "cm", "coin_m_perpetual"].includes(s)) return "COIN_M";
  if (s === "spot") return "SPOT";
  return s.toUpperCase();
}

export function parseBigIntSafe(v: unknown): bigint | null {
  if (typeof v === "bigint") return v;
  if (typeof v === "string" && /^-?\d+$/.test(v.trim())) return BigInt(v.trim());
  if (typeof v === "number" && Number.isFinite(v) && Number.isSafeInteger(v)) return BigInt(v);
  if (typeof v === "number" && Number.isFinite(v)) return BigInt(Math.trunc(v));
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

function healthFromState(stateVal: unknown): number {
  if (stateVal === undefined || stateVal === null || String(stateVal).trim() === "") return 1;
  const s = String(stateVal).trim().toUpperCase();
  return ["LIVE", "SYNCHRONIZED", "HEALTHY", "OK"].includes(s) ? 1 : 0;
}

export async function importLocalBrowserFiles(
  fileList: FileList | File[],
  append = false,
  onProgress?: (done: number, total: number, stage: string) => void,
  shouldCancel?: () => boolean,
): Promise<IndexImportSummary> {
  const t0 = performance.now();
  const files = Array.from(fileList);

  // Stage into temporary maps first so malformed or canceled import NEVER wipes existing browserStore!
  const nextQuotes = append ? new Map(browserStore.quotesByKey) : new Map<string, BrowserQuoteRow>();
  const nextTrades = append ? new Map(browserStore.tradesByKey) : new Map<string, BrowserTradeRow>();
  const nextL2 = append
    ? new Map(browserStore.l2ByKey)
    : new Map<string, L2FrameRecord & { market: string; symbol: string; ts_big: bigint; exch_big: bigint | null }>();
  const nextLiqs = append ? new Map(browserStore.liqsByKey) : new Map<string, BrowserLiqRow>();
  const nextFiles = append ? [...browserStore.files] : ([] as ExportedFileSummary[]);

  let quotesInserted = 0;
  let quotesDeduped = 0;
  let tradesInserted = 0;
  let tradesDeduped = 0;
  let l2Inserted = 0;
  let l2Deduped = 0;
  let liqsInserted = 0;
  let rowsRead = 0;
  let rowsAccepted = 0;
  let rowsRejected = 0;
  let firstErrorLine: number | null = null;
  let firstErrorDetail: string | null = null;

  for (let fi = 0; fi < files.length; fi++) {
    if (shouldCancel?.()) throw new Error("CANCELED");
    const file = files[fi];
    onProgress?.(fi, files.length, `读取并校验 ${file.name}`);
    const text = await file.text();
    const lines = text.split(/\r?\n/);
    const layers = new Set<string>();
    let detectedMarket: string | null = null;
    let detectedSymbol: string | null = null;
    let fileRows = 0;

    for (let li = 0; li < lines.length; li++) {
      if (li % 4000 === 0 && shouldCancel?.()) throw new Error("CANCELED");
      const line = lines[li].trim();
      if (!line) continue;
      rowsRead += 1;
      fileRows += 1;
      let obj: Record<string, unknown>;
      try {
        obj = parseJsonLineLossless(line);
      } catch (e) {
        rowsRejected += 1;
        if (firstErrorLine === null) {
          firstErrorLine = li + 1;
          firstErrorDetail = `JSON 解析失败: ${String(e)}`;
        }
        continue;
      }

      const mkt = normMarket(typeof obj.market === "string" ? obj.market : undefined, detectedMarket ?? "USD_M");
      const sym =
        typeof obj.symbol === "string" && obj.symbol.trim()
          ? obj.symbol.trim().toUpperCase()
          : "UNKNOWN";
      if (mkt !== "UNKNOWN") detectedMarket ??= mkt;
      if (sym !== "UNKNOWN") detectedSymbol ??= sym;
      const src = typeof obj.source === "string" && obj.source.trim() ? obj.source.trim() : "recorder";
      const recType = String(obj.record_type ?? obj.event_type ?? "");
      const health = healthFromState(obj.state);

      if ((obj.bids && obj.asks) || recType === "OrderBookSnapshotEvent") {
        const ts = parseBigIntSafe(obj.receive_time_utc_ns ?? obj.ts_recv_ns ?? obj.ts_ns);
        const bids = parseLevelsJs(obj.bids);
        const asks = parseLevelsJs(obj.asks);
        if (ts === null || !bids.length || !asks.length) {
          rowsRejected += 1;
          continue;
        }
        const exchRaw =
          parseBigIntSafe(
            obj.event_time_utc_ns ??
              obj.ts_event_ns ??
              obj.transaction_time_utc_ns ??
              obj.exchange_event_time_ns ??
              obj.exchange_transaction_time_ns,
          ) ??
          (() => {
            const ms = parseBigIntSafe(obj.exchange_transaction_time_ms ?? obj.exchange_event_time_ms);
            return ms !== null && ms > 0n ? ms * 1_000_000n : null;
          })();
        const exchTs = exchRaw !== null && exchRaw > 0n ? exchRaw : null;
        const bestBid = bids[0][0];
        const bestAsk = asks[0][0];
        const mid = parseNumSafe(obj.mid_price ?? obj.mid) ?? 0.5 * (bestBid + bestAsk);
        const spread = parseNumSafe(obj.spread) ?? Math.max(0, bestAsk - bestBid);
        const imb5 = parseNumSafe(obj.top_5_depth_imbalance) ?? calcImb(bids, asks, 5);
        const imb10 = parseNumSafe(obj.top_10_depth_imbalance) ?? calcImb(bids, asks, 10);
        const uid = String(obj.update_id ?? obj.last_update_id ?? "0");
        const l2Key = `${mkt}|${sym}|${ts.toString()}|${uid}`;
        rowsAccepted += 1;
        if (nextL2.has(l2Key)) {
          l2Deduped += 1;
        } else {
          nextL2.set(l2Key, {
            market: mkt,
            symbol: sym,
            ts_big: ts,
            exch_big: exchTs,
            ts_ns: ts.toString(),
            exch_ts_ns: exchTs !== null ? exchTs.toString() : null,
            update_id: uid,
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
          l2Inserted += 1;
        }
        const qKey = `${mkt}|${sym}|${ts.toString()}|${bestBid}|${bestAsk}`;
        if (nextQuotes.has(qKey)) {
          quotesDeduped += 1;
        } else {
          nextQuotes.set(qKey, { market: mkt, symbol: sym, ts_ns: ts, exch_ts_ns: exchTs, bid: bestBid, ask: bestAsk, mid, health, source: src });
          quotesInserted += 1;
        }
        layers.add("l2_orderbook");
        layers.add("bbo_quotes");
      } else if (recType === "liquidation" || recType === "LiquidationEvent" || obj.stream === "liquidation") {
        const ts = parseBigIntSafe(obj.receive_time_utc_ns ?? obj.ts_recv_ns ?? obj.trade_time_utc_ns ?? obj.event_time_utc_ns);
        if (ts === null) {
          rowsRejected += 1;
          continue;
        }
        const exchTs =
          parseBigIntSafe(obj.trade_time_utc_ns ?? obj.event_time_utc_ns ?? obj.ts_event_ns) ??
          (parseBigIntSafe(obj.trade_time_ms) !== null ? parseBigIntSafe(obj.trade_time_ms)! * 1_000_000n : ts);
        const side = String(obj.side ?? "UNKNOWN").toUpperCase();
        const price = parseNumSafe(obj.price) ?? 0;
        const avgPrice = parseNumSafe(obj.average_price ?? obj.avg_price) || price;
        const origQty = parseNumSafe(obj.original_quantity ?? obj.orig_qty ?? obj.quantity) ?? 0;
        const filledQty = parseNumSafe(obj.accumulated_filled_quantity ?? obj.last_filled_quantity ?? obj.filled_qty ?? obj.quantity) ?? origQty;
        const notional = Math.abs(avgPrice * filledQty);
        const lKey = `${mkt}|${sym}|${ts.toString()}|${side}|${price}|${origQty}`;
        rowsAccepted += 1;
        if (!nextLiqs.has(lKey)) {
          nextLiqs.set(lKey, {
            market: mkt,
            symbol: sym,
            ts_ns: ts.toString(),
            exch_ts_ns: exchTs.toString(),
            ts_big: ts,
            exch_big: exchTs,
            side,
            price,
            avg_price: avgPrice,
            orig_qty: origQty,
            filled_qty: filledQty,
            notional_usdt: notional,
            source: src,
          });
          liqsInserted += 1;
        }
        layers.add("liquidations");
      } else if (recType === "agg_trade" || recType === "AggTradeEvent" || obj.agg_trade_id !== undefined || obj.aggregate_trade_id !== undefined) {
        const ts = parseBigIntSafe(obj.receive_time_utc_ns ?? obj.ts_recv_ns ?? obj.trade_time_utc_ns ?? obj.ts_event_ns);
        const price = parseNumSafe(obj.price);
        const qty = parseNumSafe(obj.quantity ?? obj.qty);
        if (ts === null || price === null || qty === null) {
          rowsRejected += 1;
          continue;
        }
        const exchTs =
          parseBigIntSafe(obj.trade_time_utc_ns ?? obj.trade_time_ns ?? obj.ts_event_ns ?? obj.event_time_utc_ns) ??
          (parseBigIntSafe(obj.trade_time_ms) !== null ? parseBigIntSafe(obj.trade_time_ms)! * 1_000_000n : ts);
        const aggId = String(obj.agg_trade_id ?? obj.aggregate_trade_id ?? `${ts}_${rowsRead}`);
        const dedupKey = `${mkt}|${sym}|${aggId}`;
        rowsAccepted += 1;
        if (nextTrades.has(dedupKey)) {
          tradesDeduped += 1;
        } else {
          nextTrades.set(dedupKey, {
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
      } else if (
        recType === "BookTickerEvent" ||
        recType === "book_ticker" ||
        obj.stream === "book_ticker" ||
        (obj.best_bid_price !== undefined && obj.best_ask_price !== undefined) ||
        (obj.best_bid !== undefined && obj.best_ask !== undefined) ||
        (obj.bid_price !== undefined && obj.ask_price !== undefined)
      ) {
        const ts = parseBigIntSafe(obj.receive_time_utc_ns ?? obj.ts_recv_ns ?? obj.ts_ns);
        const bid = parseNumSafe(obj.best_bid_price ?? obj.best_bid ?? obj.bid_price);
        const ask = parseNumSafe(obj.best_ask_price ?? obj.best_ask ?? obj.ask_price);
        if (ts === null || bid === null || ask === null) {
          rowsRejected += 1;
          continue;
        }
        const exchRaw =
          parseBigIntSafe(
            obj.event_time_utc_ns ??
              obj.exchange_transaction_time_ns ??
              obj.exchange_event_time_ns ??
              obj.ts_event_ns,
          ) ??
          (() => {
            const ms = parseBigIntSafe(obj.exchange_transaction_time_ms ?? obj.exchange_event_time_ms);
            return ms !== null && ms > 0n ? ms * 1_000_000n : null;
          })();
        const exchTs = exchRaw !== null && exchRaw > 0n ? exchRaw : null;
        const mid = parseNumSafe(obj.mid_price ?? obj.mid) ?? 0.5 * (bid + ask);
        const qKey = `${mkt}|${sym}|${ts.toString()}|${bid}|${ask}`;
        rowsAccepted += 1;
        if (nextQuotes.has(qKey)) {
          quotesDeduped += 1;
        } else {
          nextQuotes.set(qKey, { market: mkt, symbol: sym, ts_ns: ts, exch_ts_ns: exchTs, bid, ask, mid, health, source: src });
          quotesInserted += 1;
        }
        layers.add("bbo_quotes");
      } else {
        rowsRejected += 1;
        if (firstErrorLine === null) {
          firstErrorLine = li + 1;
          firstErrorDetail = `不支持的记录类型: ${recType}`;
        }
      }
    }

    if (fileRows > 0 && layers.size > 0) {
      nextFiles.push({
        file_path: file.name,
        file_name: file.name,
        format: file.name.endsWith(".csv") ? "csv" : "jsonl",
        size_bytes: file.size,
        sha256: `browser_local_${file.size}`,
        available_layers: Array.from(layers).sort(),
        market: detectedMarket,
        symbol: detectedSymbol,
        row_count_estimate: fileRows,
      });
    }
  }

  // Non-wiping safety: if zero valid rows accepted and rejections occurred, preserve existing store!
  if (rowsAccepted === 0 && rowsRejected > 0) {
    const hadExisting =
      browserStore.l2ByKey.size > 0 || browserStore.tradesByKey.size > 0 || browserStore.quotesByKey.size > 0;
    return {
      status: hadExisting ? "REJECTED_PRESERVED_EXISTING" : "REJECTED_NO_VALID_ROWS",
      index_path: "browser://local-imported-files",
      schema_version: "2",
      files_imported: files.map((f) => f.name),
      quotes_inserted: 0,
      quotes_deduplicated: 0,
      trades_inserted: 0,
      trades_deduplicated: 0,
      l2_frames_inserted: 0,
      l2_frames_deduplicated: 0,
      liquidations_inserted: 0,
      rows_read: rowsRead,
      rows_accepted: 0,
      rows_rejected: rowsRejected,
      conflicts_detected: 0,
      first_error_line: firstErrorLine,
      first_error_detail: firstErrorDetail,
      markets: [],
      symbols: [],
      elapsed_ms: performance.now() - t0,
    };
  }

  browserStore.quotesByKey = nextQuotes;
  browserStore.tradesByKey = nextTrades;
  browserStore.l2ByKey = nextL2;
  browserStore.liqsByKey = nextLiqs;
  browserStore.files = nextFiles;

  const mkts = new Set<string>();
  const syms = new Set<string>();
  for (const q of browserStore.quotesByKey.values()) {
    mkts.add(q.market);
    syms.add(q.symbol);
  }
  for (const t of browserStore.tradesByKey.values()) {
    mkts.add(t.market);
    syms.add(t.symbol);
  }
  for (const f of browserStore.l2ByKey.values()) {
    mkts.add(f.market);
    syms.add(f.symbol);
  }

  return {
    status: rowsRejected > 0 ? "OK_WITH_WARNINGS" : "OK",
    index_path: "browser://local-imported-files",
    schema_version: "2",
    files_imported: files.map((f) => f.name),
    quotes_inserted: quotesInserted,
    quotes_deduplicated: quotesDeduped,
    trades_inserted: tradesInserted,
    trades_deduplicated: tradesDeduped,
    l2_frames_inserted: l2Inserted,
    l2_frames_deduplicated: l2Deduped,
    liquidations_inserted: liqsInserted,
    rows_read: rowsRead,
    rows_accepted: rowsAccepted,
    rows_rejected: rowsRejected,
    conflicts_detected: 0,
    first_error_line: firstErrorLine,
    first_error_detail: firstErrorDetail,
    markets: Array.from(mkts).sort(),
    symbols: Array.from(syms).sort(),
    elapsed_ms: performance.now() - t0,
  };
}

export async function getInitialConfig(): Promise<WorkbenchConfig> {
  if (isTauriRuntime()) {
    return tauriInvoke<WorkbenchConfig>("get_initial_config");
  }
  return {
    default_data_root: "（浏览器预览模式：请点击下方“导入本地真实 JSONL 文件”）",
    default_workspace_root: "（浏览器预览模式仅支持只读真实文件查看）",
    default_recorder_bin: "binance-data-mcp",
    default_python_bin: "python3",
    default_research_script: "scripts/bq_research_mcp.py",
    python_resolved_from: "browser_preview_no_shell",
    recorder_resolved_from: "browser_preview_no_shell",
    app_cache_dir: "browser://cache",
    benchmarks_dir: "browser://benchmarks",
    platform: "browser",
  };
}

export async function diagnoseToolchain(): Promise<ToolchainDiagnostics> {
  if (isTauriRuntime()) {
    return tauriInvoke<ToolchainDiagnostics>("diagnose_toolchain");
  }
  return {
    ok: false,
    platform: "browser",
    items: [
      {
        name: "Tauri 桌面运行环境",
        ok: false,
        resolved_path: "browser",
        resolved_from: "browser",
        detail: "当前运行在浏览器预览模式，无法直接启动本地 MCP 子进程或访问磁盘目录。",
        remediation: "请启动打包后的 macOS / Windows 桌面客户端以启用完整本地目录与双 MCP 功能。",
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
  const hasFiles = browserStore.files.length > 0;
  return {
    status: hasFiles ? "OK" : "EMPTY",
    root_path: path,
    recorder_root: path,
    source_kind: hasFiles ? "browser_local_files" : "empty",
    revision_id: null,
    manifest_sha256: null,
    manifest_sha_verified: false,
    markets: Array.from(new Set(browserStore.files.map((f) => f.market).filter((x): x is string => Boolean(x)))),
    symbols: Array.from(new Set(browserStore.files.map((f) => f.symbol).filter((x): x is string => Boolean(x)))),
    streams: Array.from(new Set(browserStore.files.flatMap((f) => f.available_layers))),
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
    disk_usage: {
      recorder_bytes: 0,
      vision_bytes: 0,
      rest_cache_bytes: 0,
      results_bytes: browserStore.files.reduce((acc, f) => acc + f.size_bytes, 0),
      jobs_bytes: 0,
      partial_files_count: 0,
    },
    partitions: [],
    chunks_sample: [],
    exported_files: browserStore.files,
    remote_paths_blocked_offline: 0,
    next_action: hasFiles
      ? "已导入真实本地行情文件，可直接前往“行情总览”或“行情回放”页面查看。"
      : "当前尚未导入真实数据。请点击“导入真实行情文件”选择本地 Recorder 导出的 JSONL / CSV 文件。",
  };
}

export async function inspectResearchWorkspace(path: string): Promise<ResearchWorkspaceInspection> {
  if (isTauriRuntime()) {
    return tauriInvoke<ResearchWorkspaceInspection>("inspect_research_workspace", { path });
  }
  return {
    status: "EMPTY",
    workspace_root: path,
    experiments_root: path,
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
    throw new Error("浏览器预览模式请使用文件选择器调用 importLocalBrowserFiles。");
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

export async function startImportTask(params: {
  dataRoot: string;
  revisionId: string | null;
  filePaths: string[];
  marketOverride?: string | null;
  symbolOverride?: string | null;
  appendExisting?: boolean;
}): Promise<BackgroundTaskSnapshot> {
  if (isTauriRuntime()) {
    return tauriInvoke<BackgroundTaskSnapshot>("start_import_task", {
      dataRoot: params.dataRoot,
      revisionId: params.revisionId,
      filePaths: params.filePaths,
      marketOverride: params.marketOverride ?? null,
      symbolOverride: params.symbolOverride ?? null,
      appendExisting: params.appendExisting ?? false,
    });
  }
  throw new Error("浏览器模式请使用 startBrowserImportTask。");
}

export function startBrowserImportTask(
  files: FileList | File[],
  append: boolean,
  onDone: (sum: IndexImportSummary | null, err: string | null) => void,
): BackgroundTaskSnapshot {
  browserTaskSeq += 1;
  const now = Date.now();
  const id = `browser-task-${now}-${browserTaskSeq}`;
  const fileArr = Array.from(files);
  const snap: BackgroundTaskSnapshot = {
    id,
    provider: "local_rust",
    provider_job_id: null,
    operation: "导入本地真实行情文件",
    scope: `${fileArr.length} 个文件`,
    sequence: 1,
    stage: "已排队",
    state: "running",
    completed: 0,
    total: fileArr.length,
    unit: "files",
    started_at_ms: now,
    updated_at_ms: now,
    error: null,
    result_ref: null,
    cancel_capability: "cooperative",
  };
  const entry = { snap, canceled: false };
  browserTasks.set(id, entry);

  void importLocalBrowserFiles(
    fileArr,
    append,
    (done, total, stage) => {
      entry.snap.completed = done;
      entry.snap.total = total;
      entry.snap.stage = stage;
      entry.snap.sequence += 1;
      entry.snap.updated_at_ms = Date.now();
    },
    () => entry.canceled,
  )
    .then((sum) => {
      if (entry.canceled) {
        entry.snap.state = "canceled";
        entry.snap.stage = "已取消，原数据未受影响";
        entry.snap.sequence += 1;
        entry.snap.updated_at_ms = Date.now();
        onDone(null, "CANCELED");
        return;
      }
      if (sum.status.startsWith("REJECTED")) {
        entry.snap.state = "failed";
        entry.snap.stage = "导入被拒绝（已保留原数据）";
        entry.snap.error = sum.first_error_detail ?? sum.status;
        entry.snap.sequence += 1;
        entry.snap.updated_at_ms = Date.now();
        onDone(sum, entry.snap.error);
        return;
      }
      entry.snap.state = "completed";
      entry.snap.stage = "导入完成";
      entry.snap.completed = fileArr.length;
      entry.snap.result_ref = sum as unknown as Record<string, unknown>;
      entry.snap.sequence += 1;
      entry.snap.updated_at_ms = Date.now();
      onDone(sum, null);
    })
    .catch((err) => {
      if (String(err).includes("CANCELED") || entry.canceled) {
        entry.snap.state = "canceled";
        entry.snap.stage = "已停止并清理临时数据";
      } else {
        entry.snap.state = "failed";
        entry.snap.stage = "导入失败";
        entry.snap.error = String(err);
      }
      entry.snap.sequence += 1;
      entry.snap.updated_at_ms = Date.now();
      onDone(null, String(err));
    });

  return { ...snap };
}

export async function startScanTask(path: string, offline: boolean): Promise<BackgroundTaskSnapshot> {
  if (isTauriRuntime()) {
    return tauriInvoke<BackgroundTaskSnapshot>("start_scan_task", { path, offline });
  }
  browserTaskSeq += 1;
  const now = Date.now();
  return {
    id: `browser-scan-${now}-${browserTaskSeq}`,
    provider: "local_rust",
    provider_job_id: null,
    operation: "扫描本地目录",
    scope: path,
    sequence: 1,
    stage: "已完成",
    state: "completed",
    completed: 1,
    total: 1,
    unit: "dirs",
    started_at_ms: now,
    updated_at_ms: now,
    error: null,
    result_ref: null,
    cancel_capability: "none",
  };
}

export async function getBackgroundTasks(): Promise<BackgroundTaskSnapshot[]> {
  if (isTauriRuntime()) {
    return tauriInvoke<BackgroundTaskSnapshot[]>("get_background_tasks");
  }
  return Array.from(browserTasks.values())
    .map((e) => ({ ...e.snap }))
    .sort((a, b) => b.started_at_ms - a.started_at_ms);
}

export async function cancelBackgroundTask(taskId: string): Promise<BackgroundTaskSnapshot | null> {
  if (isTauriRuntime()) {
    return tauriInvoke<BackgroundTaskSnapshot | null>("cancel_background_task", { taskId });
  }
  const entry = browserTasks.get(taskId);
  if (!entry) return null;
  entry.canceled = true;
  if (!["completed", "failed", "canceled"].includes(entry.snap.state)) {
    entry.snap.state = "cancel_requested";
    entry.snap.stage = "正在停止…";
    entry.snap.sequence += 1;
    entry.snap.updated_at_ms = Date.now();
  }
  return { ...entry.snap };
}

export async function inspectIndexInventory(dataRoot: string, revisionId: string | null): Promise<IndexInventory> {
  if (isTauriRuntime()) {
    return tauriInvoke<IndexInventory>("inspect_index_inventory", { dataRoot, revisionId });
  }
  const mkts = new Set<string>();
  const syms = new Set<string>();
  let minTs: bigint | null = null;
  let maxTs: bigint | null = null;
  const pushTs = (t: bigint) => {
    if (minTs === null || t < minTs) minTs = t;
    if (maxTs === null || t > maxTs) maxTs = t;
  };
  for (const q of browserStore.quotesByKey.values()) {
    mkts.add(q.market);
    syms.add(q.symbol);
    pushTs(q.ts_ns);
  }
  for (const t of browserStore.tradesByKey.values()) {
    mkts.add(t.market);
    syms.add(t.symbol);
    pushTs(t.ts_ns);
  }
  for (const f of browserStore.l2ByKey.values()) {
    mkts.add(f.market);
    syms.add(f.symbol);
    pushTs(f.ts_big);
  }
  const hasAny =
    browserStore.quotesByKey.size + browserStore.tradesByKey.size + browserStore.l2ByKey.size > 0;
  return {
    status: hasAny ? "OK" : "EMPTY",
    index_path: "browser://local-imported-files",
    schema_version: hasAny ? "2" : null,
    markets: Array.from(mkts).sort(),
    symbols: Array.from(syms).sort(),
    quotes_count: browserStore.quotesByKey.size,
    trades_count: browserStore.tradesByKey.size,
    l2_frames_count: browserStore.l2ByKey.size,
    min_ts_ns: minTs !== null ? (minTs as bigint).toString() : null,
    max_ts_ns: maxTs !== null ? (maxTs as bigint).toString() : null,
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
  const getTs = (q: BrowserQuoteRow): bigint | null => (params.clockMode === "exchange_diagnostic" ? q.exch_ts_ns : q.ts_ns);

  const filtered = Array.from(browserStore.quotesByKey.values())
    .filter((q) => {
      if (q.market !== mkt || q.symbol !== sym) return false;
      const ts = getTs(q);
      if (ts === null) return false;
      if (sBig !== null && ts < sBig) return false;
      if (eBig !== null && ts >= eBig) return false;
      if (cutBig !== null && ts > cutBig) return false;
      return true;
    })
    .sort((a, b) => {
      const ta = getTs(a)!;
      const tb = getTs(b)!;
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
  const lo = getTs(filtered[0])!;
  const hi = getTs(filtered[filtered.length - 1])!;
  const maxB = Math.max(32, Math.min(2400, params.maxBuckets ?? 480));
  const span = hi > lo ? hi - lo : 1n;
  const bktNs = span / BigInt(maxB) > 0n ? span / BigInt(maxB) : 1n;

  const buckets = new Map<bigint, BrowserQuoteRow[]>();
  for (const row of filtered) {
    const k = (getTs(row)! - lo) / bktNs;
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
    if (tsFirst === null || tsLast === null) continue;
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
  const getVisTs = (t: BrowserTradeRow) => (params.clockMode === "exchange_diagnostic" ? t.exch_ts_ns : t.ts_ns);

  // P0 Causal Separation:
  // Filter visibility strictly by visible clock (receive_ts <= T),
  // bucket natural candles by EXCHANGE trade time (exch_ts_ns) and order by (exch_ts_ns, agg_trade_id)!
  const trades = Array.from(browserStore.tradesByKey.values())
    .filter((tr) => {
      if (tr.market !== mkt || tr.symbol !== sym) return false;
      const vts = getVisTs(tr);
      if (sBig !== null && vts < sBig) return false;
      if (eBig !== null && vts >= eBig) return false;
      if (cutBig !== null && vts > cutBig) return false;
      return true;
    })
    .sort((a, b) => {
      if (a.exch_ts_ns !== b.exch_ts_ns) return a.exch_ts_ns < b.exch_ts_ns ? -1 : 1;
      const ai = parseBigIntSafe(a.agg_trade_id);
      const bi = parseBigIntSafe(b.agg_trade_id);
      if (ai !== null && bi !== null && ai !== bi) return ai < bi ? -1 : 1;
      return a.agg_trade_id.localeCompare(b.agg_trade_id);
    });

  interface Acc {
    openTs: bigint;
    open: number;
    high: number;
    low: number;
    close: number;
    volume: number;
    buyVolume: number;
    sellVolume: number;
    buyNotional: number;
    sellNotional: number;
    pvSum: number;
    count: number;
    health: number;
    maxRecvTs: bigint;
    source: string;
  }

  const byBar = new Map<bigint, Acc>();
  let totalVol = 0;
  let minVis: bigint | null = null;
  let maxVis: bigint | null = null;
  for (const tr of trades) {
    const vts = getVisTs(tr);
    if (minVis === null || vts < minVis) minVis = vts;
    if (maxVis === null || vts > maxVis) maxVis = vts;
    const openTs = (tr.exch_ts_ns / barNs) * barNs;
    const notional = tr.price * tr.qty;
    totalVol += tr.qty;
    const bv = tr.buyer_is_maker ? 0 : tr.qty;
    const sv = tr.buyer_is_maker ? tr.qty : 0;
    const bn = tr.buyer_is_maker ? 0 : notional;
    const sn = tr.buyer_is_maker ? notional : 0;
    const cur = byBar.get(openTs);
    if (!cur) {
      byBar.set(openTs, {
        openTs,
        open: tr.price,
        high: tr.price,
        low: tr.price,
        close: tr.price,
        volume: tr.qty,
        buyVolume: bv,
        sellVolume: sv,
        buyNotional: bn,
        sellNotional: sn,
        pvSum: notional,
        count: 1,
        health: tr.health,
        maxRecvTs: tr.ts_ns,
        source: tr.source,
      });
    } else {
      if (tr.price > cur.high) cur.high = tr.price;
      if (tr.price < cur.low) cur.low = tr.price;
      cur.close = tr.price;
      cur.volume += tr.qty;
      cur.buyVolume += bv;
      cur.sellVolume += sv;
      cur.buyNotional += bn;
      cur.sellNotional += sn;
      cur.pvSum += notional;
      cur.count += 1;
      if (tr.health < cur.health) cur.health = tr.health;
      if (tr.ts_ns > cur.maxRecvTs) cur.maxRecvTs = tr.ts_ns;
    }
  }

  const bars: TradeKlineBar[] = Array.from(byBar.entries())
    .sort((a, b) => (a[0] < b[0] ? -1 : 1))
    .map(([, acc]) => {
      const closeTs = acc.openTs + barNs;
      const isForming = cutBig !== null ? closeTs > cutBig : false;
      const lateRevision = !isForming && acc.maxRecvTs >= closeTs;
      const barStatus = isForming ? "forming" : lateRevision ? "late_revision" : "closed";
      return {
        open_ts_ns: acc.openTs.toString(),
        close_ts_ns: closeTs.toString(),
        open: acc.open,
        high: acc.high,
        low: acc.low,
        close: acc.close,
        volume: acc.volume,
        buy_volume: acc.buyVolume,
        sell_volume: acc.sellVolume,
        buy_notional: acc.buyNotional,
        sell_notional: acc.sellNotional,
        vwap: acc.volume > 0 ? acc.pvSum / acc.volume : acc.close,
        trade_count: acc.count,
        is_forming: isForming,
        late_revision: lateRevision,
        bar_status: barStatus,
        health: acc.health,
        source: acc.source,
      };
    });

  return {
    status: bars.length ? "OK" : "EMPTY",
    track_kind: "trade_klines",
    clock_mode: params.clockMode,
    market: mkt,
    symbol: sym,
    interval_ns: barNs.toString(),
    t0_ns: minVis !== null ? minVis.toString() : "0",
    t1_ns: maxVis !== null ? maxVis.toString() : "0",
    visible_cutoff_ns: params.visibleCutoffNs ?? null,
    total_trades_in_window: trades.length,
    total_volume: totalVol,
    returned_bars: bars.length,
    query_ms: performance.now() - t0,
    warning: null,
    bars,
  };
}

export async function queryTradeAnalytics(params: {
  dataRoot: string;
  revisionId: string | null;
  market: string;
  symbol: string;
  startNs?: string | null;
  endNs?: string | null;
  clockMode: ClockMode;
  visibleCutoffNs?: string | null;
  minBigNotionalUsdt?: number;
}): Promise<TradeAnalyticsResponse> {
  if (isTauriRuntime()) {
    return tauriInvoke<TradeAnalyticsResponse>("query_trade_analytics", {
      dataRoot: params.dataRoot,
      revisionId: params.revisionId,
      market: params.market,
      symbol: params.symbol,
      startNs: params.startNs ?? null,
      endNs: params.endNs ?? null,
      clockMode: params.clockMode,
      visibleCutoffNs: params.visibleCutoffNs ?? null,
      minBigNotionalUsdt: params.minBigNotionalUsdt ?? 100_000,
    });
  }
  const mkt = normMarket(params.market);
  const sym = params.symbol.trim().toUpperCase();
  const sBig = parseBigIntSafe(params.startNs);
  const eBig = parseBigIntSafe(params.endNs);
  const cutBig = parseBigIntSafe(params.visibleCutoffNs);
  const minBig = params.minBigNotionalUsdt ?? 100_000;
  const getVisTs = (t: BrowserTradeRow) => (params.clockMode === "exchange_diagnostic" ? t.exch_ts_ns : t.ts_ns);

  let totalTrades = 0;
  let totalVolume = 0;
  let buyNotional = 0;
  let sellNotional = 0;
  let large100k = 0;
  let large500k = 0;
  let large1m = 0;
  const bigTrades: BigTradeRecord[] = [];
  const topTrades: BigTradeRecord[] = [];

  for (const tr of browserStore.tradesByKey.values()) {
    if (tr.market !== mkt || tr.symbol !== sym) continue;
    const vts = getVisTs(tr);
    if (sBig !== null && vts < sBig) continue;
    if (eBig !== null && vts >= eBig) continue;
    if (cutBig !== null && vts > cutBig) continue;
    const notional = tr.price * tr.qty;
    totalTrades += 1;
    totalVolume += tr.qty;
    if (tr.buyer_is_maker) sellNotional += notional;
    else buyNotional += notional;
    if (notional >= 100_000) large100k += 1;
    if (notional >= 500_000) large500k += 1;
    if (notional >= 1_000_000) large1m += 1;
    const rec: BigTradeRecord = {
      agg_trade_id: tr.agg_trade_id,
      ts_ns: tr.ts_ns.toString(),
      exch_ts_ns: tr.exch_ts_ns.toString(),
      price: tr.price,
      qty: tr.qty,
      notional_usdt: notional,
      buyer_is_maker: tr.buyer_is_maker,
      source: tr.source,
    };
    if (notional >= minBig && bigTrades.length < 4000) bigTrades.push(rec);
    if (topTrades.length < 20 || notional > topTrades[topTrades.length - 1].notional_usdt) {
      topTrades.push(rec);
      topTrades.sort((a, b) => b.notional_usdt - a.notional_usdt);
      if (topTrades.length > 20) topTrades.length = 20;
    }
  }

  return {
    status: totalTrades > 0 ? "OK" : "EMPTY",
    clock_mode: params.clockMode,
    market: mkt,
    symbol: sym,
    visible_cutoff_ns: params.visibleCutoffNs ?? null,
    total_trades: totalTrades,
    total_volume: totalVolume,
    total_buy_notional: buyNotional,
    total_sell_notional: sellNotional,
    net_taker_notional: buyNotional - sellNotional,
    large_100k_count: large100k,
    large_500k_count: large500k,
    large_1m_count: large1m,
    big_trades: bigTrades,
    top_trades: topTrades,
  };
}

export async function queryLiquidations(params: {
  dataRoot: string;
  revisionId: string | null;
  market: string;
  symbol?: string | null;
  startNs?: string | null;
  endNs?: string | null;
  clockMode: ClockMode;
  visibleCutoffNs?: string | null;
  limit?: number;
}): Promise<LiquidationsResponse> {
  if (isTauriRuntime()) {
    return tauriInvoke<LiquidationsResponse>("query_liquidations", {
      dataRoot: params.dataRoot,
      revisionId: params.revisionId,
      market: params.market,
      symbol: params.symbol ?? null,
      startNs: params.startNs ?? null,
      endNs: params.endNs ?? null,
      clockMode: params.clockMode,
      visibleCutoffNs: params.visibleCutoffNs ?? null,
      limit: params.limit ?? 50,
    });
  }
  const mkt = normMarket(params.market);
  const sym = params.symbol && params.symbol !== "ALL" ? params.symbol.trim().toUpperCase() : null;
  const sBig = parseBigIntSafe(params.startNs);
  const eBig = parseBigIntSafe(params.endNs);
  const cutBig = parseBigIntSafe(params.visibleCutoffNs);
  const getVisTs = (r: BrowserLiqRow) => (params.clockMode === "exchange_diagnostic" ? r.exch_big : r.ts_big);

  const syms = new Set<string>();
  const matched: BrowserLiqRow[] = [];
  let totalNotional = 0;

  for (const r of browserStore.liqsByKey.values()) {
    if (r.market !== mkt) continue;
    const vts = getVisTs(r);
    if (sBig !== null && vts < sBig) continue;
    if (eBig !== null && vts >= eBig) continue;
    if (cutBig !== null && vts > cutBig) continue;
    syms.add(r.symbol);
    if (sym && r.symbol !== sym) continue;
    matched.push(r);
    totalNotional += r.notional_usdt;
  }
  matched.sort((a, b) => b.notional_usdt - a.notional_usdt);
  const lim = Math.max(1, Math.min(500, params.limit ?? 50));

  return {
    status: matched.length > 0 ? "OK" : "EMPTY",
    clock_mode: params.clockMode,
    market: mkt,
    symbol: sym,
    visible_cutoff_ns: params.visibleCutoffNs ?? null,
    total_observed: matched.length,
    total_notional_usdt: totalNotional,
    symbols_observed: Array.from(syms).sort(),
    records: matched.slice(0, lim),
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
  offset?: number;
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
      offset: params.offset ?? 0,
    });
  }
  const t0 = performance.now();
  const mkt = normMarket(params.market);
  const sym = params.symbol.trim().toUpperCase();
  const sBig = parseBigIntSafe(params.startNs);
  const eBig = parseBigIntSafe(params.endNs);
  const cutBig = parseBigIntSafe(params.visibleCutoffNs);
  const getTs = (f: L2FrameRecord & { ts_big: bigint; exch_big: bigint | null }): bigint | null =>
    params.clockMode === "exchange_diagnostic" ? f.exch_big : f.ts_big;

  const allForSym = Array.from(browserStore.l2ByKey.values()).filter((f) => f.market === mkt && f.symbol === sym);
  const missingExchCount = allForSym.filter((f) => f.exch_big === null).length;

  const filtered = allForSym
    .filter((f) => {
      const ts = getTs(f);
      if (ts === null) return false;
      if (sBig !== null && ts < sBig) return false;
      if (eBig !== null && ts >= eBig) return false;
      if (cutBig !== null && ts > cutBig) return false;
      return true;
    })
    .sort((a, b) => {
      const ta = getTs(a)!;
      const tb = getTs(b)!;
      return ta < tb ? -1 : ta > tb ? 1 : 0;
    });

  const lim = Math.max(1, Math.min(20_000, params.limit ?? 500));
  const off = Math.max(0, params.offset ?? 0);
  const sliced = filtered.slice(off, off + lim);

  return {
    status: sliced.length ? "OK" : "EMPTY",
    clock_mode: params.clockMode,
    market: mkt,
    symbol: sym,
    t0_ns: filtered.length ? getTs(filtered[0])!.toString() : "0",
    t1_ns: filtered.length ? getTs(filtered[filtered.length - 1])!.toString() : "0",
    visible_cutoff_ns: params.visibleCutoffNs ?? null,
    total_frames_in_window: filtered.length,
    missing_exchange_ts_count: missingExchCount,
    returned_frames: sliced.length,
    query_ms: performance.now() - t0,
    warning:
      params.clockMode === "exchange_diagnostic" && missingExchCount > 0
        ? `交易所诊断时钟：共有 ${missingExchCount} 帧盘口缺少原始交易所时间戳（已留空且不以接收时间替代）。`
        : null,
    frames: sliced,
  };
}

export async function queryL2AsOf(params: {
  dataRoot: string;
  revisionId: string | null;
  market: string;
  symbol: string;
  clockMode: ClockMode;
  cursorTsNs: string;
  maxAgeNs?: string;
}): Promise<L2AsOfResponse> {
  if (isTauriRuntime()) {
    return tauriInvoke<L2AsOfResponse>("query_l2_as_of", {
      dataRoot: params.dataRoot,
      revisionId: params.revisionId,
      market: params.market,
      symbol: params.symbol,
      clockMode: params.clockMode,
      cursorTsNs: params.cursorTsNs,
      maxAgeNs: params.maxAgeNs ?? "30000000000",
    });
  }
  const mkt = normMarket(params.market);
  const sym = params.symbol.trim().toUpperCase();
  const curBig = parseBigIntSafe(params.cursorTsNs) ?? 0n;
  const maxAgeBig = parseBigIntSafe(params.maxAgeNs) ?? 30_000_000_000n;
  const getTs = (f: L2FrameRecord & { ts_big: bigint; exch_big: bigint | null }): bigint | null =>
    params.clockMode === "exchange_diagnostic" ? f.exch_big : f.ts_big;

  const allSym = Array.from(browserStore.l2ByKey.values()).filter((f) => f.market === mkt && f.symbol === sym);
  const missingExchCount = allSym.filter((f) => f.exch_big === null).length;
  const all = allSym
    .filter((f) => getTs(f) !== null)
    .sort((a, b) => {
      const ta = getTs(a)!;
      const tb = getTs(b)!;
      return ta < tb ? -1 : ta > tb ? 1 : 0;
    });

  if (!all.length) {
    const isMissingExch = params.clockMode === "exchange_diagnostic" && allSym.length > 0;
    return {
      status: isMissingExch ? "MISSING_EXCHANGE_TIME" : "NO_ORDERBOOK",
      clock_mode: params.clockMode,
      market: mkt,
      symbol: sym,
      cursor_ts_ns: curBig.toString(),
      max_age_ns: maxAgeBig.toString(),
      age_ns: null,
      stale: true,
      frame: null,
      available_window_min_ns: null,
      available_window_max_ns: null,
      total_frames_for_symbol: allSym.length,
      missing_exchange_ts_count: missingExchCount,
      message: isMissingExch
        ? `当前标的共 ${allSym.length} 帧盘口全部缺少原始交易所时间戳（已留空，请切换“策略可见时间”查看）。`
        : "当前标的尚未导入盘口帧。",
    };
  }

  const minNs = getTs(all[0])!.toString();
  const maxNs = getTs(all[all.length - 1])!.toString();
  let chosen: (L2FrameRecord & { ts_big: bigint; exch_big: bigint | null }) | null = null;
  for (const f of all) {
    if (getTs(f)! <= curBig) chosen = f;
    else break;
  }

  if (!chosen) {
    return {
      status: "BEFORE_FIRST_FRAME",
      clock_mode: params.clockMode,
      market: mkt,
      symbol: sym,
      cursor_ts_ns: curBig.toString(),
      max_age_ns: maxAgeBig.toString(),
      age_ns: null,
      stale: true,
      frame: null,
      available_window_min_ns: minNs,
      available_window_max_ns: maxNs,
      total_frames_for_symbol: all.length,
      missing_exchange_ts_count: missingExchCount,
      message: "当前游标早于首帧盘口到达时刻，盘口为空。",
    };
  }

  const age = curBig - getTs(chosen)!;
  const stale = age > maxAgeBig || chosen.health === 0;
  const status = chosen.health === 0 ? "GAP_CLEARED" : age > maxAgeBig ? "STALE_OUT_OF_WINDOW" : "OK";
  const message =
    chosen.health === 0
      ? "盘口处于断流/失同步状态，已清空旧盘口等待快照接桥。"
      : age > maxAgeBig
        ? `当前时段无新鲜盘口（最近观测距今 ${(Number(age) / 1e9).toFixed(1)} 秒，超过鲜度上限）。`
        : null;

  return {
    status,
    clock_mode: params.clockMode,
    market: mkt,
    symbol: sym,
    cursor_ts_ns: curBig.toString(),
    max_age_ns: maxAgeBig.toString(),
    age_ns: age.toString(),
    stale,
    frame: stale ? null : chosen,
    available_window_min_ns: minNs,
    available_window_max_ns: maxNs,
    total_frames_for_symbol: all.length,
    message,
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
      limit: params.limit ?? 40,
    });
  }
  const mkt = normMarket(params.market);
  const sym = params.symbol.trim().toUpperCase();
  const cutBig = parseBigIntSafe(params.visibleCutoffNs);
  const getTs = (t: BrowserTradeRow) => (params.clockMode === "exchange_diagnostic" ? t.exch_ts_ns : t.ts_ns);

  const trades: RecentTradeRecord[] = Array.from(browserStore.tradesByKey.values())
    .filter((t) => t.market === mkt && t.symbol === sym && (cutBig === null || getTs(t) <= cutBig))
    .sort((a, b) => {
      const ta = getTs(a);
      const tb = getTs(b);
      if (ta !== tb) return ta > tb ? -1 : 1;
      return b.agg_trade_id.localeCompare(a.agg_trade_id);
    })
    .slice(0, params.limit ?? 40)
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
    status: trades.length ? "OK" : "EMPTY",
    clock_mode: params.clockMode,
    market: mkt,
    symbol: sym,
    visible_cutoff_ns: params.visibleCutoffNs ?? null,
    trades,
  };
}

export async function listBenchmarkSuites(): Promise<SuiteCatalogEntry[]> {
  if (isTauriRuntime()) {
    return tauriInvoke<SuiteCatalogEntry[]>("list_benchmark_suites");
  }
  return [
    {
      id: "synthetic_1m_quote_rollup",
      runner: "workbench-bench",
      data_origin: "SYNTHETIC_BENCHMARK_ONLY",
      description: "独立合成 100 万行报价索引构建、冷首查、100ms rollup 边界一致性与 p95/max 延迟测试。",
      command_hint: "workbench-bench --suite synthetic_1m_quote_rollup --rows 1000000",
    },
    {
      id: "real_archive_replay_latency",
      runner: "workbench-bench",
      data_origin: "READONLY_REAL_ARCHIVE_COPY",
      description: "从指定真实 JSONL/CSV 只读输入构建隔离临时索引并测试真实归档重放延迟。",
      command_hint: "workbench-bench --suite real_archive_replay_latency --input <path>",
    },
    {
      id: "chunk_sha256_throughput",
      runner: "workbench-bench",
      data_origin: "SYNTHETIC_BENCHMARK_ONLY",
      description: "独立合成 16 MiB 流式 SHA-256 吞吐量与同长度篡改拦截验证。",
      command_hint: "workbench-bench --suite chunk_sha256_throughput",
    },
    {
      id: "query_window_boundary_parity",
      runner: "workbench-bench",
      data_origin: "SYNTHETIC_BENCHMARK_ONLY",
      description: "隔离半开窗 [start, end) 与 visible_cutoff_ns 前缀截断逐项语义等价核对。",
      command_hint: "workbench-bench --suite query_window_boundary_parity",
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
    throw new Error("独立 Benchmark 需在桌面端 Tauri 运行或通过命令行运行 `workbench-bench`。");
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
    throw new Error("浏览器预览模式无法启动本地 stdio MCP 子进程，请在桌面客户端中运行。");
  }
  const command = params.server === "recorder" ? params.cfg.default_recorder_bin : params.cfg.default_python_bin;
  const args =
    params.server === "recorder"
      ? ["serve"]
      : [params.cfg.default_research_script, "--workspace", params.workspaceRoot];
  const env: Record<string, string> =
    params.server === "recorder"
      ? { BINANCE_MCP_DATA_DIR: params.dataRoot }
      : { BQ_RESEARCH_WORKSPACE: params.workspaceRoot, BINANCE_MCP_DATA_DIR: params.dataRoot };

  return tauriInvoke<Record<string, unknown>>("mcp_call_tool", {
    server: params.server,
    command,
    args,
    env,
    toolName: params.toolName,
    arguments: params.arguments,
  });
}

export async function startArchiveIndexTask(params: {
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
}): Promise<BackgroundTaskSnapshot> {
  if (!isTauriRuntime()) {
    throw new Error("归档流式建索引需在桌面端 Tauri 运行。");
  }
  return tauriInvoke<BackgroundTaskSnapshot>("start_archive_index_task", {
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
}

export async function mcpDisconnect(server: string): Promise<boolean> {
  if (!isTauriRuntime()) return false;
  return tauriInvoke<boolean>("mcp_disconnect", { server });
}
