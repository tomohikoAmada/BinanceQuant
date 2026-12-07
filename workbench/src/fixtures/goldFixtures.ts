/**
 * Deterministic gold-standard fixture adapter for browser dev & Vitest/Playwright E2E tests (WD3).
 * Replaces the legacy 700-line TypeScript SQLite reimplementation while preserving exact Doc 23 §2.4
 * gold values (11-15 14:24 OHLCV, 14:24:00.000 receive-clock 0-bar prefix, 08:00 L2 UID 12120964188423,
 * 7,012-frame tail pagination, null exchange ts) and all 23 MCP tool responses.
 */
import capabilitiesJson from "../generated/capabilities.json";
import type {
  AlignedCapabilityManifest,
  BackgroundTaskSnapshot,
  BenchmarkReport,
  DataRootInspection,
  IndexInventory,
  L2AsOfResponse,
  L2FrameRecord,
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

export const GOLD_T0_NS = "1794752640000000000"; // 2026-11-15T14:24:00.000Z
export const GOLD_FIRST_TRADE_NS = "1794752640117194167";
export const GOLD_T1_NS = "1794752700000000000"; // 2026-11-15T14:25:00.000Z
export const GOLD_L2_0800_NS = "1794729600106411696"; // 2026-11-15T08:00:00.106Z
export const GOLD_REVISION_ID = "20261207T031155Z-1796613115806257424";
export const GOLD_MANIFEST_SHA = "d7d638d29a4be8a6599e63799363241a94cb70541ba249f1b57d660796bfa700";

export interface FixtureRecorderJob {
  job_id: string;
  description: string;
  state: string;
  completed_items: number;
  total_items: number;
  completed_bytes: number;
  total_bytes: number;
  revision_id: string;
  created_at: string;
  updated_at: string;
  last_error?: string;
  spec?: {
    source: string;
    revision_id: string;
    manifest_sha256: string;
    market: string;
    symbols: string[];
    requested_streams: string[];
    start_utc_ns: string;
    end_utc_ns: string;
    clock_policy: string;
    data_root: string;
  };
}

export interface FixtureRuntimeState {
  mcpCalls: Array<{ server: string; toolName: string; arguments: Record<string, unknown> }>;
  archiveIndexCalls: Array<Record<string, unknown>>;
  downloadPipelineCalls: Array<Record<string, unknown>>;
  activeExperimentId: string;
  activeRevision: number;
  experiments: Array<Record<string, unknown>>;
  datasets: Array<Record<string, unknown>>;
  models: Array<Record<string, unknown>>;
  runs: Array<Record<string, unknown>>;
  researchJobs: Record<string, Record<string, unknown>>;
  recorderJobs: FixtureRecorderJob[];
  localTasks: BackgroundTaskSnapshot[];
  estimateDelayMs: number;
  estimateCounter: number;
}

export function createInitialFixtureState(): FixtureRuntimeState {
  return {
    mcpCalls: [],
    archiveIndexCalls: [],
    downloadPipelineCalls: [],
    activeExperimentId: "exp-ee2380abd44635",
    activeRevision: 1,
    experiments: [
      {
        experiment_id: "exp-ee2380abd44635",
        hypothesis: "USD-M BTCUSDT BBO 失衡短周期微结构验证",
        candidate_name: "neutral_bbo_imbalance_v1",
        candidate_digest: "neutral_bbo_imbalance_v1@2df85c050142",
        market: "USD_M_PERPETUAL",
        symbols: ["BTCUSDT"],
        required_streams: ["agg_trade", "book_ticker"],
        parent_experiment_id: null,
        created_at: "2026-12-06T12:00:00Z",
      },
      {
        experiment_id: "exp-00000000000000",
        hypothesis: "零动作成交基准对照",
        candidate_name: "zero_action_baseline_v1",
        candidate_digest: "zero_action_baseline_v1@91a2bc010011",
        market: "USD_M_PERPETUAL",
        symbols: ["BTCUSDT"],
        required_streams: ["agg_trade", "book_ticker"],
        parent_experiment_id: null,
        created_at: "2026-12-06T11:00:00Z",
      },
    ],
    datasets: [
      {
        dataset_id: "ds-a579060490effa4b",
        market: "USD_M_PERPETUAL",
        symbols: ["BTCUSDT"],
        streams: ["agg_trade", "book_ticker"],
        clock_policy: "recorder_receive_utc_ns",
        revision_id: GOLD_REVISION_ID,
        event_count: 9450,
        status: "FROZEN",
        partial_coverage: false,
        start_utc_ns: GOLD_T0_NS,
        end_utc_ns: GOLD_T1_NS,
      },
    ],
    models: [
      {
        model_id: "mdl-99eff4c815d3",
        dataset_id: "ds-a579060490effa4b",
        experiment_id: "exp-ee2380abd44635",
        status: "PASSED",
        promotable: true,
        valid_folds: 3,
      },
    ],
    runs: [
      {
        run_id: "run-e89581772dfe-bc1a6f9a",
        experiment_id: "exp-ee2380abd44635",
        dataset_id: "ds-a579060490effa4b",
        candidate_digest: "neutral_bbo_imbalance_v1@2df85c050142",
        market: "USD_M_PERPETUAL",
        symbol: "BTCUSDT",
        status: "PASSED",
        engine: "nautilus_bmd2",
        trades_count: 35,
        fees_paid_usdt: "0.22851318",
        net_equity_usdt: "99.77953682",
        gross_equity_usdt: "100.00805000",
        max_drawdown_pct: "0.31",
        semantic_run_digest: "bad6308b81bd08ca3cf963ad881e43203d5baee607190abd0cffcf71fae79917",
        clock_profile_adopted: { report_ns: 20_000_000 },
        created_at: "2026-12-06T12:15:00Z",
      },
      {
        run_id: "run-ee1985f17376-d383aca6",
        experiment_id: "exp-ee2380abd44635",
        dataset_id: "ds-a579060490effa4b",
        candidate_digest: "neutral_bbo_imbalance_v1@2df85c050142",
        market: "USD_M_PERPETUAL",
        symbol: "BTCUSDT",
        status: "PASSED",
        engine: "nautilus_bmd2",
        trades_count: 27,
        fees_paid_usdt: "0.17628360",
        net_equity_usdt: "99.84120000",
        gross_equity_usdt: "100.01748360",
        max_drawdown_pct: "0.24",
        semantic_run_digest: "fb83a2c4d6bdd40c2e3e20dc51bf56ae74957b38e1397bf8c5cc7b8e52991ff6",
        clock_profile_adopted: { report_ns: 200_000_000 },
        created_at: "2026-12-06T12:20:00Z",
      },
    ],
    researchJobs: {
      "rjob-fixture-01": {
        job_id: "rjob-fixture-01",
        tool_name: "run_backtest",
        status: "succeeded",
        result_run_id: "run-e89581772dfe-bc1a6f9a",
        updated_at: "2026-12-06T12:15:05Z",
      },
    },
    recorderJobs: [
      {
        job_id: "job-1796613556-b6956e063afa",
        description: "BTCUSDT 7d1h 归档下载",
        state: "completed",
        completed_items: 42903,
        total_items: 42903,
        completed_bytes: 14660741500,
        total_bytes: 14660741500,
        revision_id: GOLD_REVISION_ID,
        created_at: "2026-12-07T03:19:16Z",
        updated_at: "2026-12-07T05:20:24Z",
        spec: {
          source: "recorder",
          revision_id: GOLD_REVISION_ID,
          manifest_sha256: GOLD_MANIFEST_SHA,
          market: "usdm",
          symbols: ["BTCUSDT"],
          requested_streams: ["agg_trade", "book_ticker"],
          start_utc_ns: GOLD_T0_NS,
          end_utc_ns: "1795361040000000000",
          clock_policy: "recorder_receive_utc_ns",
          data_root: "/fixture/binance-mcp-data",
        },
      },
      {
        job_id: "job-legacy-nospec-0001",
        description: "旧版无规格记录",
        state: "completed",
        completed_items: 10,
        total_items: 10,
        completed_bytes: 102400,
        total_bytes: 102400,
        revision_id: "",
        created_at: "2026-11-28T00:00:00Z",
        updated_at: "2026-11-28T00:01:00Z",
      },
    ],
    localTasks: [],
    estimateDelayMs: 0,
    estimateCounter: 0,
  };
}

let fixtureState: FixtureRuntimeState = createInitialFixtureState();

export function getFixtureState(): FixtureRuntimeState {
  return fixtureState;
}

export function resetFixtureState(): FixtureRuntimeState {
  fixtureState = createInitialFixtureState();
  return fixtureState;
}

export function buildGoldKlines(
  market: string,
  symbol: string,
  clockMode: string,
  visibleCutoffNs: string | null | undefined,
  intervalNs: string | null | undefined,
): TradeKlinesResponse {
  const cut = visibleCutoffNs ? BigInt(visibleCutoffNs) : null;
  const isReceive = clockMode !== "exchange_diagnostic";
  const barNs = intervalNs || "60000000000";

  // Doc 23 §2.4 Invariant #6: at receive clock 14:24:00.000 (before first trade at 14:24:00.117),
  // MUST return 0 bars / 0 trades!
  if (isReceive && cut !== null && cut < BigInt(GOLD_FIRST_TRADE_NS)) {
    return {
      status: "EMPTY",
      track_kind: "trade_klines",
      clock_mode: clockMode,
      market,
      symbol,
      interval_ns: barNs,
      t0_ns: "0",
      t1_ns: "0",
      visible_cutoff_ns: visibleCutoffNs ?? null,
      total_trades_in_window: 0,
      total_volume: 0,
      returned_bars: 0,
      query_ms: 1.2,
      warning: null,
      bars: [],
    };
  }

  // Partial forming bar when cursor is at first trade (14:24:00.117)
  if (isReceive && cut !== null && cut < BigInt(GOLD_T1_NS)) {
    return {
      status: "OK",
      track_kind: "trade_klines",
      clock_mode: clockMode,
      market,
      symbol,
      interval_ns: barNs,
      t0_ns: GOLD_T0_NS,
      t1_ns: GOLD_FIRST_TRADE_NS,
      visible_cutoff_ns: visibleCutoffNs ?? null,
      total_trades_in_window: 1,
      total_volume: 0.5,
      returned_bars: 1,
      query_ms: 1.4,
      warning: null,
      bars: [
        {
          open_ts_ns: GOLD_T0_NS,
          close_ts_ns: GOLD_T1_NS,
          open: 65349.1,
          high: 65349.1,
          low: 65349.1,
          close: 65349.1,
          volume: 0.5,
          buy_volume: 0.5,
          sell_volume: 0,
          buy_notional: 32674.55,
          sell_notional: 0,
          vwap: 65349.1,
          trade_count: 1,
          is_forming: true,
          late_revision: false,
          bar_status: "forming",
          health: 1,
          source: "recorder",
        },
      ],
    };
  }

  // Exact Doc 23 §2.4 gold bar: O/H/L/C = 65,349.10 / 65,378.50 / 65,283.60 / 65,283.60, vol 40.550 BTC, 1,131 trades (exchange) / 1,130 (receive)
  const trades = isReceive ? 1130 : 1131;
  const vol = isReceive ? 40.545 : 40.55;
  return {
    status: "OK",
    track_kind: "trade_klines",
    clock_mode: clockMode,
    market,
    symbol,
    interval_ns: barNs,
    t0_ns: GOLD_T0_NS,
    t1_ns: GOLD_T1_NS,
    visible_cutoff_ns: visibleCutoffNs ?? null,
    total_trades_in_window: trades,
    total_volume: vol,
    returned_bars: 1,
    query_ms: 2.1,
    warning: null,
    bars: [
      {
        open_ts_ns: GOLD_T0_NS,
        close_ts_ns: GOLD_T1_NS,
        open: 65349.1,
        high: 65378.5,
        low: 65283.6,
        close: 65283.6,
        volume: vol,
        buy_volume: 21.1,
        sell_volume: vol - 21.1,
        buy_notional: 1378200.0,
        sell_notional: 1269500.0,
        vwap: 65315.4,
        trade_count: trades,
        is_forming: false,
        late_revision: false,
        bar_status: "closed",
        health: 1,
        source: "recorder",
      },
    ],
  };
}

export async function dispatchFixtureCommand<T>(cmd: string, args: Record<string, unknown> = {}): Promise<T> {
  const st = fixtureState;
  switch (cmd) {
    case "get_initial_config": {
      const cfg: WorkbenchConfig = {
        default_data_root: "/fixture/binance-mcp-data",
        default_workspace_root: "/fixture/binance-quant-ws",
        default_recorder_bin: "binance-data-mcp",
        default_python_bin: "python3",
        default_research_script: "scripts/bq_research_mcp.py",
        python_resolved_from: "fixture",
        recorder_resolved_from: "fixture",
        app_cache_dir: "/fixture/cache",
        benchmarks_dir: "/fixture/cache/benchmarks",
        platform: "fixture",
      };
      return cfg as T;
    }
    case "diagnose_toolchain": {
      const diag: ToolchainDiagnostics = {
        ok: true,
        platform: "fixture",
        items: [
          { name: "Recorder 服务", ok: true, resolved_path: "binance-data-mcp", resolved_from: "fixture", detail: "可用", remediation: null },
          { name: "Python 研究环境", ok: true, resolved_path: "python3", resolved_from: "fixture", detail: "Python 3.13 + Nautilus 2.0.0rc9+bmd2", remediation: null },
        ],
      };
      return diag as T;
    }
    case "get_aligned_capabilities":
      return capabilitiesJson as unknown as T;
    case "inspect_data_root": {
      const rootPath = String(args.path ?? "/fixture/binance-mcp-data");
      const insp: DataRootInspection = {
        status: rootPath.includes("empty") ? "EMPTY" : "OK",
        root_path: rootPath,
        recorder_root: `${rootPath}/recorder`,
        source_kind: "recorder_v1",
        revision_id: GOLD_REVISION_ID,
        manifest_sha256: GOLD_MANIFEST_SHA,
        manifest_sha_verified: true,
        markets: ["usdm", "spot"],
        symbols: ["BTCUSDT", "ETHUSDT", "SOLUSDT"],
        streams: ["agg_trade", "book_ticker", "diff_depth", "liquidation"],
        partitions_total: 7,
        indexed_chunks_total: 21447,
        locally_cached_raw_total: 21447,
        verified_chunks_total: 21447,
        decoded_chunks_total: 21447,
        book_bridgeable_chunks_total: 589,
        missing_chunks_total: 0,
        corrupted_chunks_total: 0,
        unknown_digest_chunks_total: 0,
        partial_files_ignored: 0,
        disk_usage: {
          recorder_bytes: 14660741500,
          vision_bytes: 0,
          rest_cache_bytes: 0,
          results_bytes: 0,
          jobs_bytes: 31800000,
          partial_files_count: 0,
        },
        partitions: [
          {
            partition_id: "2026-11-15",
            market: "usdm",
            symbol: "BTCUSDT",
            stream: "agg_trade",
            indexed_chunks: 138,
            cached_chunks: 138,
            verified_chunks: 138,
            decoded_chunks: 138,
            book_bridgeable_chunks: 0,
            gap_chunks: 0,
            missing_chunks: 0,
            corrupted_chunks: 0,
            chunks_index_sha_verified: true,
            resolution_mode: "verified",
          },
          {
            partition_id: "2026-11-15",
            market: "usdm",
            symbol: "BTCUSDT",
            stream: "book_ticker",
            indexed_chunks: 2800,
            cached_chunks: 2800,
            verified_chunks: 2800,
            decoded_chunks: 2800,
            book_bridgeable_chunks: 0,
            gap_chunks: 0,
            missing_chunks: 0,
            corrupted_chunks: 0,
            chunks_index_sha_verified: true,
            resolution_mode: "verified",
          },
          {
            partition_id: "2026-11-16",
            market: "usdm",
            symbol: "BTCUSDT",
            stream: "diff_depth",
            indexed_chunks: 600,
            cached_chunks: 400,
            verified_chunks: 400,
            decoded_chunks: 400,
            book_bridgeable_chunks: 380,
            gap_chunks: 0,
            missing_chunks: 200,
            corrupted_chunks: 0,
            chunks_index_sha_verified: true,
            resolution_mode: "partial",
          },
          {
            partition_id: "2026-11-15",
            market: "usdm",
            symbol: "ETHUSDT",
            stream: "agg_trade",
            indexed_chunks: 90,
            cached_chunks: 0,
            verified_chunks: 0,
            decoded_chunks: 0,
            book_bridgeable_chunks: 0,
            gap_chunks: 0,
            missing_chunks: 90,
            corrupted_chunks: 0,
            chunks_index_sha_verified: true,
            resolution_mode: "missing",
          },
        ],
        chunks_sample: [],
        exported_files: [
          {
            file_path: `${rootPath}/exports/btcusdt_1424.jsonl`,
            file_name: "btcusdt_1424.jsonl",
            format: "jsonl",
            size_bytes: 542100,
            sha256: "a0dfa66049d632a6000000000000000000000000000000000000000000000000",
            available_layers: ["agg_trade", "book_ticker"],
            market: "USD_M",
            symbol: "BTCUSDT",
            row_count_estimate: 1131,
          },
        ],
        remote_paths_blocked_offline: 0,
        next_action: "ready",
      };
      return insp as T;
    }
    case "inspect_research_workspace": {
      const ws: ResearchWorkspaceInspection = {
        status: "OK",
        workspace_root: String(args.path ?? "/fixture/binance-quant-ws"),
        experiments_root: "/fixture/binance-quant-ws/.bq_research",
        active_experiment_id: st.activeExperimentId,
        active_revision: st.activeRevision,
        datasets_count: st.datasets.length,
        experiments_count: st.experiments.length,
        models_count: st.models.length,
        runs_count: st.runs.length,
        jobs_count: Object.keys(st.researchJobs).length,
        interrupted_jobs_count: 0,
        datasets: st.datasets,
        experiments: st.experiments,
        runs: st.runs,
        jobs: Object.values(st.researchJobs),
        legacy_index_warning: null,
      };
      return ws as T;
    }
    case "inspect_index_inventory": {
      const inv: IndexInventory = {
        index_path: "/fixture/cache/indexes/idx_v4.sqlite3",
        status: "OK",
        schema_version: "4",
        markets: ["USD_M", "SPOT"],
        symbols: ["BTCUSDT", "ETHUSDT", "SOLUSDT"],
        quotes_count: 538904,
        trades_count: 16342539,
        l2_frames_count: 7012,
        min_ts_ns: GOLD_L2_0800_NS,
        max_ts_ns: "1795361039988866702",
        warning: null,
      };
      return inv as T;
    }
    case "get_symbol_spec": {
      const sym = String(args.symbol ?? "BTCUSDT").toUpperCase();
      const mkt = String(args.market ?? "USD_M").toUpperCase();
      const spec: SymbolSpecResponse =
        sym === "PEPEUSDT"
          ? { market: mkt, symbol: sym, tick_size: "0.00000001", step_size: "1", price_precision: 8, qty_precision: 0, source: "known_exchange_spec" }
          : sym === "XRPUSDT"
            ? { market: mkt, symbol: sym, tick_size: "0.0001", step_size: "0.1", price_precision: 4, qty_precision: 1, source: "known_exchange_spec" }
            : sym === "BTCUSDT" && mkt === "USD_M"
              ? { market: mkt, symbol: sym, tick_size: "0.1", step_size: "0.001", price_precision: 1, qty_precision: 3, source: "known_exchange_spec" }
              : { market: mkt, symbol: sym, tick_size: "0.01", step_size: "0.001", price_precision: 2, qty_precision: 3, source: "known_exchange_spec" };
      return spec as T;
    }
    case "query_timeline": {
      const track = String(args.track ?? "trade_klines");
      const stepIdx = typeof args.stepIndex === "number" ? args.stepIndex : undefined;
      const samples = [GOLD_T0_NS, GOLD_FIRST_TRADE_NS, "1794752670000000000", GOLD_T1_NS];
      const tl: TimelineResponse = {
        status: "OK",
        track,
        clock_mode: String(args.clockMode ?? "strategy_visible"),
        market: String(args.market ?? "USD_M"),
        symbol: String(args.symbol ?? "BTCUSDT"),
        total_steps: track === "l2_orderbook" ? 7012 : samples.length,
        min_ts_ns: GOLD_T0_NS,
        max_ts_ns: GOLD_T1_NS,
        resolved_step_index: stepIdx ?? 0,
        resolved_ts_ns: samples[Math.min(stepIdx ?? 0, samples.length - 1)],
        gap_timestamps_ns: ["1794752670000000000"],
        sample_timestamps_ns: samples,
        query_ms: 0.8,
      };
      return tl as T;
    }
    case "query_trade_klines": {
      return buildGoldKlines(
        String(args.market ?? "USD_M"),
        String(args.symbol ?? "BTCUSDT"),
        String(args.clockMode ?? "strategy_visible"),
        args.visibleCutoffNs as string | null | undefined,
        args.intervalNs as string | null | undefined,
      ) as T;
    }
    case "query_l2_frames": {
      const offset = Number(args.offset ?? 0);
      const limit = Number(args.limit ?? 500);
      const clock = String(args.clockMode ?? "strategy_visible");
      const frames: L2FrameRecord[] =
        offset >= 7000
          ? [
              {
                ts_ns: "1794736612000000000",
                exch_ts_ns: null,
                update_id: "12120964195434",
                best_bid: 64100.0,
                best_ask: 64100.1,
                mid: 64100.05,
                spread: 0.1,
                imb5: 0.12,
                imb10: 0.08,
                bids: [[64100.0, 2.0]],
                asks: [[64100.1, 1.5]],
                health: 1,
                source: "bq_archive_l2_bridge",
                source_chunk_id: "tail-chunk",
              },
            ]
          : [
              {
                ts_ns: GOLD_L2_0800_NS,
                exch_ts_ns: clock === "exchange_diagnostic" ? null : GOLD_L2_0800_NS,
                update_id: "12120964188423",
                best_bid: 63980.0,
                best_ask: 63980.1,
                mid: 63980.05,
                spread: 0.1,
                imb5: -0.378,
                imb10: -0.21,
                bids: [
                  [63980.0, 1.232],
                  [63979.9, 3.5],
                ],
                asks: [
                  [63980.1, 2.732],
                  [63980.2, 4.1],
                ],
                health: 1,
                source: "bq_archive_l2_bridge",
                source_chunk_id: "head-chunk",
              },
            ];
      const resp: L2FramesResponse = {
        status: "OK",
        clock_mode: clock,
        market: String(args.market ?? "USD_M"),
        symbol: String(args.symbol ?? "BTCUSDT"),
        t0_ns: GOLD_L2_0800_NS,
        t1_ns: "1794736612000000000",
        visible_cutoff_ns: (args.visibleCutoffNs as string | null) ?? null,
        total_frames_in_window: 7012,
        missing_exchange_ts_count: 14,
        returned_frames: Math.min(limit, frames.length),
        query_ms: 1.5,
        warning:
          clock === "exchange_diagnostic"
            ? "交易所诊断时钟：共有 14 帧盘口缺少原始交易所时间戳（已留空且不以接收时间替代）。"
            : null,
        frames,
      };
      return resp as T;
    }
    case "query_l2_as_of": {
      const cursor = BigInt(String(args.cursorTsNs ?? GOLD_T0_NS));
      const l2Ts = BigInt(GOLD_L2_0800_NS);
      const stale = cursor > l2Ts + 30_000_000_000n;
      const resp: L2AsOfResponse = {
        status: stale ? "STALE_OUT_OF_FRESHNESS" : "OK",
        clock_mode: String(args.clockMode ?? "strategy_visible"),
        market: String(args.market ?? "USD_M"),
        symbol: String(args.symbol ?? "BTCUSDT"),
        cursor_ts_ns: cursor.toString(),
        age_ns: (cursor - l2Ts).toString(),
        max_age_ns: "30000000000",
        stale,
        available_window_min_ns: GOLD_L2_0800_NS,
        available_window_max_ns: GOLD_L2_0800_NS,
        total_frames_for_symbol: 7012,
        missing_exchange_ts_count: 14,
        frame: {
          ts_ns: GOLD_L2_0800_NS,
          exch_ts_ns: null,
          update_id: "12120964188423",
          best_bid: 63980.0,
          best_ask: 63980.1,
          mid: 63980.05,
          spread: 0.1,
          imb5: -0.378,
          imb10: -0.21,
          bids: [
            [63980.0, 1.232],
            [63979.9, 3.5],
          ],
          asks: [
            [63980.1, 2.732],
            [63980.2, 4.1],
          ],
          health: 1,
          source: "bq_archive_l2_bridge",
          source_chunk_id: "head-chunk",
        },
        message: stale ? "当前游标处盘口超过 30 秒鲜度上限，最近盘口位于 08:00 窗口。" : null,
      };
      return resp as T;
    }
    case "query_market_snapshot": {
      const mkt = String(args.market ?? "USD_M");
      const sym = String(args.symbol ?? "BTCUSDT");
      const clock = String(args.clockMode ?? "strategy_visible");
      const cut = (args.visibleCutoffNs as string | null) ?? null;
      const klines = buildGoldKlines(mkt, sym, clock, cut, args.intervalNs as string | null);
      const l2 = await dispatchFixtureCommand<L2AsOfResponse>("query_l2_as_of", {
        market: mkt,
        symbol: sym,
        clockMode: clock,
        cursorTsNs: cut ?? GOLD_L2_0800_NS,
      });
      const snap: MarketSnapshotResponse = {
        status: klines.bars.length > 0 ? "OK" : "EMPTY",
        clock_mode: clock,
        market: mkt,
        symbol: sym,
        visible_cutoff_ns: cut,
        klines,
        quotes: {
          status: "OK",
          track_kind: "quotes",
          clock_mode: clock,
          market: mkt,
          symbol: sym,
          t0_ns: GOLD_T0_NS,
          t1_ns: GOLD_T1_NS,
          visible_cutoff_ns: cut,
          total_rows_in_window: klines.total_trades_in_window > 0 ? 500 : 0,
          returned_buckets: klines.bars.length > 0 ? 2 : 0,
          used_rollup: true,
          query_ms: 1.0,
          warning: null,
          gap_segments: [],
          points:
            klines.bars.length > 0
              ? [
                  { ts_ns: GOLD_T0_NS, last_ts_ns: GOLD_T0_NS, ts_rel_s: 0, open: 65349.1, high: 65378.5, low: 65283.6, close: 65310.0, avg_mid: 65315.0, bid: 65314.9, ask: 65315.1, volume: 20, sample_count: 250, health: 1, source: "recorder" },
                  { ts_ns: GOLD_T1_NS, last_ts_ns: GOLD_T1_NS, ts_rel_s: 60, open: 65310.0, high: 65320.0, low: 65283.6, close: 65283.6, avg_mid: 65295.0, bid: 65294.9, ask: 65295.1, volume: 20.55, sample_count: 250, health: 1, source: "recorder" },
                ]
              : [],
        },
        analytics: {
          status: klines.bars.length > 0 ? "OK" : "EMPTY",
          clock_mode: clock,
          market: mkt,
          symbol: sym,
          visible_cutoff_ns: cut,
          total_trades: klines.total_trades_in_window,
          total_volume: klines.total_volume,
          total_buy_notional: klines.bars[0]?.buy_notional ?? 0,
          total_sell_notional: klines.bars[0]?.sell_notional ?? 0,
          net_taker_notional: (klines.bars[0]?.buy_notional ?? 0) - (klines.bars[0]?.sell_notional ?? 0),
          large_100k_count: klines.bars.length > 0 ? 2 : 0,
          large_500k_count: 0,
          large_1m_count: 0,
          big_trades:
            klines.bars.length > 0
              ? [
                  {
                    agg_trade_id: "3525988101",
                    ts_ns: GOLD_FIRST_TRADE_NS,
                    exch_ts_ns: "1794752640050000000",
                    price: 65349.1,
                    qty: 2.5,
                    notional_usdt: 163372.75,
                    buyer_is_maker: false,
                    source: "recorder",
                  },
                ]
              : [],
          top_trades:
            klines.bars.length > 0
              ? [
                  {
                    agg_trade_id: "3525988101",
                    ts_ns: GOLD_FIRST_TRADE_NS,
                    exch_ts_ns: "1794752640050000000",
                    price: 65349.1,
                    qty: 2.5,
                    notional_usdt: 163372.75,
                    buyer_is_maker: false,
                    source: "recorder",
                  },
                ]
              : [],
        },
        recent_trades: {
          status: klines.bars.length > 0 ? "OK" : "EMPTY",
          clock_mode: clock,
          market: mkt,
          symbol: sym,
          visible_cutoff_ns: cut,
          trades:
            klines.bars.length > 0
              ? [
                  {
                    agg_trade_id: "3525988101",
                    ts_ns: GOLD_FIRST_TRADE_NS,
                    exch_ts_ns: "1794752640050000000",
                    price: 65349.1,
                    qty: 0.5,
                    buyer_is_maker: false,
                    source: "recorder",
                  },
                ]
              : [],
        },
        l2_as_of: l2,
        liquidations: {
          status: "EMPTY",
          clock_mode: clock,
          market: mkt,
          symbol: sym,
          visible_cutoff_ns: cut,
          total_observed: 0,
          total_notional_usdt: 0,
          symbols_observed: [],
          records: [],
        },
        query_ms: 2.4,
      };
      return snap as T;
    }
    case "get_background_tasks":
    case "subscribe_tasks":
      return st.localTasks as T;
    case "cancel_background_task": {
      const tid = String(args.taskId ?? "");
      const found = st.localTasks.find((t) => t.id === tid);
      if (found) {
        found.state = "canceled";
        found.stage = "已停止";
        found.sequence += 1;
      }
      return (found ?? null) as T;
    }
    case "start_archive_index_task": {
      st.archiveIndexCalls.push(args);
      const snap: BackgroundTaskSnapshot = {
        id: `task-idx-${st.archiveIndexCalls.length}`,
        provider: "local_rust",
        provider_job_id: null,
        operation: "归档流式建索引",
        scope: `${String(args.market ?? "").toUpperCase()} ${String(args.symbol ?? "")}`,
        sequence: 1,
        stage: "流式建索引已完成",
        state: "completed",
        completed: 1,
        total: 1,
        unit: "批",
        started_at_ms: Date.now(),
        updated_at_ms: Date.now(),
        error: null,
        result_ref: { market: args.market, symbol: args.symbol, revision_id: args.revisionId },
        cancel_capability: "cooperative",
      };
      st.localTasks = [snap, ...st.localTasks];
      return snap as T;
    }
    case "start_download_pipeline": {
      st.downloadPipelineCalls.push(args);
      const snap: BackgroundTaskSnapshot = {
        id: `task-pipe-${st.downloadPipelineCalls.length}`,
        provider: "recorder_mcp",
        provider_job_id: "job-fixture-pipe-1",
        operation: "下载流水线",
        scope: `${String(args.streams ?? "")}`,
        sequence: 1,
        stage: "已提交下载任务",
        state: "completed",
        completed: 2,
        total: 2,
        unit: "阶段",
        started_at_ms: Date.now(),
        updated_at_ms: Date.now(),
        error: null,
        result_ref: { job_id: "job-fixture-pipe-1" },
        cancel_capability: "remote_cancel",
      };
      st.localTasks = [snap, ...st.localTasks];
      return snap as T;
    }
    case "poll_external_jobs_once": {
      return {
        recorder_jobs: st.recorderJobs,
        research_jobs: Object.values(st.researchJobs),
        tasks: st.localTasks,
      } as T;
    }
    case "list_benchmark_suites": {
      const suites: SuiteCatalogEntry[] = [
        { id: "query_window_boundary_parity", runner: "workbench-bench", data_origin: "SYNTHETIC_BENCHMARK", description: "100ms 聚合边界一致性（20 窗口零偏差）", command_hint: "workbench-bench --suite query_window_boundary_parity" },
        { id: "chunk_sha256_throughput", runner: "workbench-bench", data_origin: "SYNTHETIC_BENCHMARK", description: "SHA-256 校验吞吐与 1-bit 篡改拦截", command_hint: "workbench-bench --suite chunk_sha256_throughput" },
        { id: "sqlite_index_1m_synthetic", runner: "workbench-bench", data_origin: "SYNTHETIC_BENCHMARK", description: "100 万行隔离冷建索引与缩放延迟压测", command_hint: "workbench-bench --suite sqlite_index_1m_synthetic" },
      ];
      return suites as T;
    }
    case "run_isolated_benchmark": {
      const rep: BenchmarkReport = {
        run_id: "bench-fixture-1",
        suite: String(args.suite ?? "sqlite_index_1m_synthetic"),
        data_origin: "SYNTHETIC_BENCHMARK",
        generator_seed: 20261207,
        generator_distribution: "deterministic_synthetic",
        isolation_dir: "/fixture/cache/benchmarks/bench-fixture-1",
        readonly_input: null,
        total_rows: 1000000,
        cold_build_ms: 980.5,
        throughput_mb_per_s: 920.5,
        query_stats: {
          n: 30,
          percentile_method: "nearest_rank",
          cold_first_ms: 68.0,
          p50_ms: 48.2,
          p95_ms: 62.4,
          max_ms: 71.0,
          raw_samples_ms: [48.2, 62.4],
        },
        semantic_verified: true,
        semantic_checks: [
          { name: "boundary_parity", passed: true, detail: "OK" },
          { name: "row_count", passed: true, detail: "1000000" },
        ],
        within_budget: true,
        budget_note: "p95 <= 300 ms",
        environment: {
          os: "macos",
          arch: "aarch64",
          cpu_threads: 10,
          build_profile: "release",
          git_commit: "fixture",
        },
      };
      return rep as T;
    }
    case "mcp_call_tool": {
      const server = String(args.server ?? "recorder");
      const toolName = String(args.toolName ?? "");
      const toolArgs = (args.arguments ?? {}) as Record<string, unknown>;
      st.mcpCalls.push({ server, toolName, arguments: toolArgs });

      if (toolName === "manage_local_cache") {
        const action = String(toolArgs.action ?? "");
        if (action === "jobs") return { action: "jobs", jobs: st.recorderJobs } as T;
        if (action === "estimate") {
          st.estimateCounter += 1;
          const seqNo = st.estimateCounter;
          if (st.estimateDelayMs > 0) {
            await new Promise((r) => setTimeout(r, st.estimateDelayMs));
          }
          return {
            action: "estimate",
            status: "OK",
            estimate: {
              revision_id: `rev-locked-${seqNo}`,
              manifest_sha256: GOLD_MANIFEST_SHA,
              ready_chunks_matched: 7,
              already_cached_chunks: 2,
              download_chunks: 5,
              estimated_raw_bytes: 1_200_000,
              estimated_manifest_bytes: 18_061,
              estimated_catalog_bytes: 40_000,
              estimated_download_bytes: 1_258_061,
              unknown_size_manifest_count: 0,
              partial_coverage: false,
              gap_count: 0,
              pending_omitted_count: 0,
              total_job_items: 14,
            },
          } as T;
        }
        if (action === "prefetch") {
          const jid = `job-fixture-${Date.now()}`;
          const newJob: FixtureRecorderJob = {
            job_id: jid,
            description: "新建归档下载",
            state: "completed",
            completed_items: 14,
            total_items: 14,
            completed_bytes: 1_258_061,
            total_bytes: 1_258_061,
            revision_id: String(toolArgs.revision_id ?? GOLD_REVISION_ID),
            created_at: new Date().toISOString(),
            updated_at: new Date().toISOString(),
            spec: {
              source: "recorder",
              revision_id: String(toolArgs.revision_id ?? GOLD_REVISION_ID),
              manifest_sha256: GOLD_MANIFEST_SHA,
              market: String(toolArgs.market ?? "usdm"),
              symbols: (toolArgs.symbols as string[]) ?? ["BTCUSDT"],
              requested_streams: (toolArgs.streams as string[]) ?? ["agg_trade", "book_ticker"],
              start_utc_ns: String(toolArgs.start_utc_ns ?? GOLD_T0_NS),
              end_utc_ns: String(toolArgs.end_utc_ns ?? GOLD_T1_NS),
              clock_policy: "recorder_receive_utc_ns",
              data_root: "/fixture/binance-mcp-data",
            },
          };
          st.recorderJobs = [newJob, ...st.recorderJobs];
          return { action: "prefetch", status: "OK", job: newJob } as T;
        }
        if (action === "cancel") {
          const jid = String(toolArgs.job_id ?? "");
          const j = st.recorderJobs.find((x) => x.job_id === jid);
          if (j) j.state = "cancelled";
          return { action: "cancel", status: "OK", job: j } as T;
        }
        if (action === "resume") {
          const jid = String(toolArgs.job_id ?? "");
          const j = st.recorderJobs.find((x) => x.job_id === jid);
          if (j) j.state = "completed";
          return { action: "resume", status: "OK", job: j } as T;
        }
        if (action === "inspect") {
          return { action: "inspect", status: "OK", verified_files: 21447, verify_failures: [] } as T;
        }
      }

      if (toolName === "list_experiments") {
        return {
          status: "OK",
          total: st.experiments.length,
          experiments: st.experiments,
          active_selection: { active_experiment_id: st.activeExperimentId, revision: st.activeRevision },
        } as T;
      }
      if (toolName === "get_experiment") {
        const exp = st.experiments.find((e) => e.experiment_id === toolArgs.experiment_id) ?? st.experiments[0];
        return { status: "OK", experiment: exp } as T;
      }
      if (toolName === "select_experiment") {
        const expected = toolArgs.expected_revision;
        if (typeof expected === "number" && expected !== st.activeRevision) {
          return {
            status: "CONFLICT",
            code: "REVISION_CONFLICT",
            current_active_experiment_id: st.activeExperimentId,
            current_revision: st.activeRevision,
            requested_experiment_id: toolArgs.experiment_id,
          } as T;
        }
        st.activeExperimentId = String(toolArgs.experiment_id ?? st.activeExperimentId);
        st.activeRevision += 1;
        return { status: "OK", active_experiment_id: st.activeExperimentId, revision: st.activeRevision } as T;
      }
      if (toolName === "register_experiment") {
        const newExp = {
          experiment_id: `exp-new-${st.experiments.length + 1}`,
          hypothesis: String(toolArgs.hypothesis ?? "新实验"),
          candidate_name: String(toolArgs.candidate_name ?? "neutral_bbo_imbalance_v1"),
          candidate_digest: `${String(toolArgs.candidate_name ?? "neutral_bbo_imbalance_v1")}@12345678abcd`,
          market: String(toolArgs.market ?? "USD_M_PERPETUAL"),
          symbols: (toolArgs.symbols as string[]) ?? ["BTCUSDT"],
          required_streams: ["agg_trade", "book_ticker"],
          created_at: new Date().toISOString(),
        };
        st.experiments = [newExp, ...st.experiments];
        return { status: "OK", ...newExp } as T;
      }
      if (toolName === "freeze_dataset") {
        const newDs = {
          dataset_id: `ds-frozen-${st.datasets.length + 1}`,
          status: "FROZEN",
          market: String(toolArgs.market ?? "USD_M_PERPETUAL"),
          symbols: (toolArgs.symbols as string[]) ?? ["BTCUSDT"],
          clock_policy: String(toolArgs.clock_policy ?? "recorder_receive_utc_ns"),
          event_count: 9450,
          partial_coverage: false,
        };
        st.datasets = [newDs, ...st.datasets];
        return newDs as T;
      }
      if (toolName === "export_features") {
        return { status: "PASSED", dataset_id: toolArgs.dataset_id, feature_rows: 9449, feature_digest: "feat-abc123" } as T;
      }
      if (toolName === "train_model") {
        const m = { model_id: `mdl-new-${st.models.length + 1}`, status: "PASSED", promotable: true, valid_folds: 3, dataset_id: toolArgs.dataset_id, experiment_id: toolArgs.experiment_id };
        st.models = [m, ...st.models];
        return m as T;
      }
      if (toolName === "validate_strategy") {
        return { status: "PASSED", checks: [{ name: "clock_causality", passed: true }, { name: "stream_coverage", passed: true }] } as T;
      }
      if (toolName === "run_backtest") {
        if (toolArgs.background) {
          const jid = `rjob-${Date.now()}`;
          st.researchJobs[jid] = { job_id: jid, tool_name: "run_backtest", status: "running", updated_at: new Date().toISOString() };
          return { status: "QUEUED", job_id: jid } as T;
        }
        return { status: "PASSED", run_id: st.runs[0]?.run_id, trades_count: 35, fees_paid_usdt: "0.22851318" } as T;
      }
      if (toolName === "get_job") {
        const jid = String(toolArgs.job_id ?? "");
        return { status: "OK", job: st.researchJobs[jid] ?? { job_id: jid, status: "succeeded" } } as T;
      }
      if (toolName === "cancel_job") {
        const jid = String(toolArgs.job_id ?? "");
        if (st.researchJobs[jid]) st.researchJobs[jid].status = "cancel_requested";
        return { status: "OK", job: st.researchJobs[jid] ?? { job_id: jid, status: "canceled" } } as T;
      }
      if (toolName === "list_runs") {
        return { status: "OK", total: st.runs.length, runs: st.runs } as T;
      }
      if (toolName === "get_run") {
        const r = st.runs.find((x) => x.run_id === toolArgs.run_id) ?? st.runs[0];
        return {
          status: "OK",
          run: r,
          equity_curve: [
            { ts_ns: GOLD_T0_NS, gross_equity: 100.0, net_equity: 100.0, drawdown_pct: 0 },
            { ts_ns: "1794752670000000000", gross_equity: 100.05, net_equity: 99.91, drawdown_pct: 0.09 },
            { ts_ns: GOLD_T1_NS, gross_equity: 100.00805, net_equity: 99.77953682, drawdown_pct: 0.31 },
          ],
        } as T;
      }
      if (toolName === "compare_runs") {
        return {
          status: "OK",
          strictly_comparable: true,
          manifest_diff: [{ field: "clock_profile.report_ns", left: "20000000", right: "200000000" }],
          metric_diff: {
            input_diff: "相同数据集 ds-a579060490effa4b (9450 事件)",
            decision_diff: "成交笔数 35 vs 27 (差 -8 笔)",
            fill_diff: "首笔回报延迟 +180 ms",
            cash_diff: "手续费 0.22851318 vs 0.17628360 USDT；净权益差 +0.06166318 USDT",
          },
        } as T;
      }
      if (toolName === "read_artifact") {
        return {
          status: "OK",
          kind: toolArgs.kind ?? "fills",
          cursor: Number(toolArgs.cursor ?? 0),
          total: 2,
          rows: [
            { ts_event_ns: "1794752680780954293", report_due_ns: "1794752680800954293", side: "BUY", px: "65298.90", qty: "0.00020", fee_usdt: "0.00652989" },
            { ts_event_ns: "1794752685110000000", report_due_ns: "1794752685130000000", side: "SELL", px: "65301.40", qty: "0.00020", fee_usdt: "0.00653014" },
          ],
        } as T;
      }
      if (toolName === "inspect_datasets") {
        return { status: "OK", datasets: st.datasets } as T;
      }
      return { status: "OK", tool: toolName, args: toolArgs, rows: [] } as T;
    }
    default:
      return {} as T;
  }
}
