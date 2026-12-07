/**
 * M-WB2 Unified Market Workspace (Browse + Replay merged into 1 page per Doc 23 §2.3):
 * - Segmented mode switch [浏览 | 回放] (single source of truth; replay bar only in replay mode!)
 * - Interval selector [1m | 5m | 15m | 1h]
 * - Main chart (~60% height, draggable split divider persisted to store) + Bottom Tabs (Taker / Big Trades / Top 20)
 * - Right Tabbed Panel (Orderbook / Trades / Liquidations / Stats) with tick/step precision & stale jump CTA
 * - Coverage Scrubber Bar + Freeze Window CTA -> Research Page
 */
import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import * as Tabs from "@radix-ui/react-tabs";
import { useWorkbenchStore } from "../stores/workbenchStore";
import {
  getSymbolSpec,
  queryL2Frames,
  queryMarketSnapshot,
  queryTimeline,
} from "../tauri/commands";
import { queryKeys } from "../queries/keys";
import { PersistentChart } from "../components/market/PersistentChart";
import { ReplayBar } from "../components/market/ReplayBar";
import { formatNsShortTime, formatNsTimestamp, type KlineIntervalSecs } from "../types";
import { formatNotional, formatPriceBySpec, formatQtyBySpec } from "../utils/format";

const INTERVALS: Array<{ secs: KlineIntervalSecs; label: string }> = [
  { secs: 60, label: "1m" },
  { secs: 300, label: "5m" },
  { secs: 900, label: "15m" },
  { secs: 3600, label: "1h" },
];

export const MarketPage: React.FC = () => {
  const {
    dataRoot,
    revisionId,
    market,
    symbol,
    windowPreset,
    windowStartNs,
    windowEndNs,
    intervalSecs,
    clock,
    timezone,
    marketMode,
    replayCursorNs,
    replayStepIndex,
    cursorVersion,
    layoutSplitPct,
    themeResolved,
    downloadWizardOpen,
    cmdPaletteOpen,
    setMarketMode,
    setIntervalSecs,
    setReplayCursor,
    setLayoutSplitPct,
    setWindow,
    openFreezeFromMarket,
    setAdvancedQueryOpen,
  } = useWorkbenchStore();

  const [showVwap, setShowVwap] = useState(true);
  const [replayTrack, setReplayTrack] = useState<"trade_klines" | "l2_orderbook">("trade_klines");
  const [l2Offset, setL2Offset] = useState(0);
  const leftColRef = useRef<HTMLDivElement | null>(null);

  const ctxKey = useMemo(
    () => ({
      dataRoot,
      revisionId,
      market,
      symbol,
      windowStartNs,
      windowEndNs,
      clock,
      cursorVersion,
    }),
    [dataRoot, revisionId, market, symbol, windowStartNs, windowEndNs, clock, cursorVersion],
  );

  const specQuery = useQuery({
    queryKey: queryKeys.symbolSpec(dataRoot, revisionId, market, symbol),
    queryFn: () => getSymbolSpec(dataRoot, revisionId, market, symbol),
    enabled: Boolean(dataRoot && symbol),
    staleTime: 60_000,
  });

  const timelineQuery = useQuery({
    queryKey: queryKeys.timeline(ctxKey, replayTrack),
    queryFn: () =>
      queryTimeline({
        dataRoot,
        revisionId,
        market,
        symbol,
        startNs: windowStartNs,
        endNs: windowEndNs,
        clockMode: clock,
        track: replayTrack,
        stepIndex: replayStepIndex,
        maxSamples: 200,
      }),
    enabled: Boolean(dataRoot && symbol),
  });

  // Initialize cursor to timeline start when entering replay mode
  useEffect(() => {
    if (marketMode === "replay" && !replayCursorNs && timelineQuery.data?.min_ts_ns) {
      setReplayCursor(0, timelineQuery.data.min_ts_ns);
    }
  }, [marketMode, replayCursorNs, timelineQuery.data?.min_ts_ns, setReplayCursor]);

  const effectiveCutoffNs = marketMode === "replay" ? replayCursorNs : null;

  const snapshotQuery = useQuery({
    queryKey: queryKeys.marketSnapshot(ctxKey, intervalSecs, effectiveCutoffNs),
    queryFn: () =>
      queryMarketSnapshot({
        dataRoot,
        revisionId,
        market,
        symbol,
        intervalNs: String(BigInt(intervalSecs) * 1_000_000_000n),
        startNs: windowStartNs,
        endNs: windowEndNs,
        clockMode: clock,
        visibleCutoffNs: effectiveCutoffNs,
      }),
    enabled: Boolean(dataRoot && symbol),
    placeholderData: (prev) => prev,
  });

  // Paginated L2 frames query (supports reaching 7,012+ tail frames via explicit offset!)
  const l2PageQuery = useQuery({
    queryKey: ["l2_frames_page", dataRoot, revisionId, market, symbol, clock, effectiveCutoffNs, l2Offset],
    queryFn: () =>
      queryL2Frames({
        dataRoot,
        revisionId,
        market,
        symbol,
        startNs: windowStartNs,
        endNs: windowEndNs,
        clockMode: clock,
        visibleCutoffNs: effectiveCutoffNs,
        limit: 50,
        offset: l2Offset,
      }),
    enabled: Boolean(dataRoot && symbol),
  });

  const snap = snapshotQuery.data;
  const spec = specQuery.data;
  const bars = snap?.klines.bars ?? [];
  const analytics = snap?.analytics;
  const recentTrades = snap?.recent_trades.trades ?? [];
  const l2AsOf = snap?.l2_as_of;
  const liquidations = snap?.liquidations;

  const handleSeekStep = useCallback(
    async (idx: number) => {
      const samples = timelineQuery.data?.sample_timestamps_ns ?? [];
      if (idx < samples.length) {
        setReplayCursor(idx, samples[idx]);
        return;
      }
      const tl = await queryTimeline({
        dataRoot,
        revisionId,
        market,
        symbol,
        startNs: windowStartNs,
        endNs: windowEndNs,
        clockMode: clock,
        track: replayTrack,
        stepIndex: idx,
        maxSamples: 2,
      });
      setReplayCursor(tl.resolved_step_index ?? idx, tl.resolved_ts_ns ?? replayCursorNs);
    },
    [timelineQuery.data, dataRoot, revisionId, market, symbol, windowStartNs, windowEndNs, clock, replayTrack, replayCursorNs, setReplayCursor],
  );

  const handleSeekTimestamp = useCallback(
    async (tsNs: string) => {
      const tl = await queryTimeline({
        dataRoot,
        revisionId,
        market,
        symbol,
        startNs: windowStartNs,
        endNs: windowEndNs,
        clockMode: clock,
        track: replayTrack,
        targetTsNs: tsNs,
        maxSamples: 2,
      });
      setReplayCursor(tl.resolved_step_index ?? 0, tl.resolved_ts_ns ?? tsNs);
    },
    [dataRoot, revisionId, market, symbol, windowStartNs, windowEndNs, clock, replayTrack, setReplayCursor],
  );

  // Draggable vertical split divider
  const handleStartDragSplit = (e: React.MouseEvent) => {
    e.preventDefault();
    const container = leftColRef.current;
    if (!container) return;
    const rect = container.getBoundingClientRect();
    const onMove = (ev: MouseEvent) => {
      const pct = ((ev.clientY - rect.top) / Math.max(200, rect.height)) * 100;
      setLayoutSplitPct(pct);
    };
    const onUp = () => {
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
    };
    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
  };

  const seriesKey = `${dataRoot}|${revisionId ?? ""}|${market}|${symbol}|${intervalSecs}|${windowPreset}|${windowStartNs ?? ""}|${windowEndNs ?? ""}|${clock}`;

  return (
    <div className="market-workspace" data-testid="market-page">
      {/* Unified Mode & Interval Toolbar */}
      <div className="row" style={{ justifyContent: "space-between" }}>
        <div className="row">
          <div className="segmented" role="group" aria-label="浏览与回放模式">
            <button
              aria-pressed={marketMode === "browse"}
              data-testid="mode-browse"
              onClick={() => setMarketMode("browse")}
            >
              浏览
            </button>
            <button
              aria-pressed={marketMode === "replay"}
              data-testid="mode-replay"
              onClick={() => setMarketMode("replay")}
              title="回放（只显示当时已知数据）"
            >
              回放
            </button>
          </div>

          <div className="segmented" role="group" aria-label="K 线周期">
            {INTERVALS.map((iv) => (
              <button
                key={iv.secs}
                aria-pressed={intervalSecs === iv.secs}
                data-testid={`interval-${iv.label}`}
                onClick={() => setIntervalSecs(iv.secs)}
              >
                {iv.label}
              </button>
            ))}
          </div>

          <label className="row" style={{ gap: 4 }}>
            <input type="checkbox" checked={showVwap} onChange={(e) => setShowVwap(e.target.checked)} />
            VWAP
          </label>

          {marketMode === "replay" && (
            <select
              aria-label="回放轨道"
              value={replayTrack}
              onChange={(e) => setReplayTrack(e.target.value as "trade_klines" | "l2_orderbook")}
            >
              <option value="trade_klines">逐笔成交轨</option>
              <option value="l2_orderbook">十档盘口轨</option>
            </select>
          )}

          {spec && (
            <span className="sub mono" data-testid="symbol-spec-badge" title={`精度来源：${spec.source}`}>
              tick {spec.tick_size} · step {spec.step_size}
            </span>
          )}
        </div>

        <div className="row">
          <span className="sub mono" data-testid="market-kline-summary">
            K 线 {snap?.klines.returned_bars ?? 0} 根 · 成交 {(snap?.klines.total_trades_in_window ?? 0).toLocaleString()} 笔 · 量{" "}
            {formatQtyBySpec(snap?.klines.total_volume ?? 0, spec)}
          </span>
          <button className="sm" onClick={() => setAdvancedQueryOpen(true)} data-testid="btn-open-advanced-query">
            高级查询
          </button>
          <button
            className="sm primary"
            data-testid="btn-freeze-window"
            onClick={() =>
              openFreezeFromMarket({
                market,
                symbol,
                startNs: windowStartNs ?? timelineQuery.data?.min_ts_ns ?? null,
                endNs: (marketMode === "replay" ? replayCursorNs : windowEndNs) ?? timelineQuery.data?.max_ts_ns ?? null,
                clock,
                revisionId,
              })
            }
          >
            冻结选区
          </button>
        </div>
      </div>

      {/* Main Split Workspace */}
      <div className="market-body">
        {/* Left: Persistent Main Chart (~60% height) + Draggable Divider + Bottom Tabs + Scrubber */}
        <div className="market-left" ref={leftColRef}>
          <div className="card" style={{ flex: `0 0 ${layoutSplitPct}%`, minHeight: 240, padding: 8, display: "flex", flexDirection: "column" }}>
            {snapshotQuery.isLoading && !snap ? (
              <div className="col" style={{ padding: 16 }}>
                <div className="skeleton" style={{ height: 28, width: "40%" }} />
                <div className="skeleton" style={{ height: 200, width: "100%" }} />
              </div>
            ) : (
              <PersistentChart
                bars={bars}
                theme={themeResolved}
                spec={spec}
                showVwap={showVwap}
                seriesKey={seriesKey}
              />
            )}
          </div>

          <div
            className="split-handle"
            role="separator"
            aria-orientation="horizontal"
            title="上下拖拽调整主图与底部面板高度"
            onMouseDown={handleStartDragSplit}
          />

          <div className="card" style={{ flex: "1 1 auto", minHeight: 130, overflow: "auto", padding: 8 }}>
            <Tabs.Root defaultValue="taker">
              <Tabs.List className="tabs-list">
                <Tabs.Trigger className="tabs-trigger" value="taker">主动买卖流</Tabs.Trigger>
                <Tabs.Trigger className="tabs-trigger" value="big">大单明细 ({analytics?.big_trades.length ?? 0})</Tabs.Trigger>
                <Tabs.Trigger className="tabs-trigger" value="top20">Top 20</Tabs.Trigger>
              </Tabs.List>

              <Tabs.Content value="taker">
                <div className="row">
                  <div className="card" style={{ flex: 1, padding: 8 }}>
                    <div className="sub">主动买入名义额</div>
                    <strong className="mono up">{formatNotional(analytics?.total_buy_notional ?? 0)} USDT</strong>
                  </div>
                  <div className="card" style={{ flex: 1, padding: 8 }}>
                    <div className="sub">主动卖出名义额</div>
                    <strong className="mono down">{formatNotional(analytics?.total_sell_notional ?? 0)} USDT</strong>
                  </div>
                  <div className="card" style={{ flex: 1, padding: 8 }}>
                    <div className="sub">净主动成交额</div>
                    <strong className={`mono ${(analytics?.net_taker_notional ?? 0) >= 0 ? "up" : "down"}`}>
                      {formatNotional(analytics?.net_taker_notional ?? 0)} USDT
                    </strong>
                  </div>
                </div>
              </Tabs.Content>

              <Tabs.Content value="big">
                <table className="wb-table">
                  <thead><tr><th>时刻</th><th>方向</th><th>价格</th><th>数量</th><th>名义额</th></tr></thead>
                  <tbody>
                    {(analytics?.big_trades ?? []).slice(0, 20).map((b) => (
                      <tr key={b.agg_trade_id}>
                        <td className="mono">{formatNsShortTime(b.ts_ns, timezone)}</td>
                        <td className={b.buyer_is_maker ? "down" : "up"}>{b.buyer_is_maker ? "SELL" : "BUY"}</td>
                        <td className="mono">{formatPriceBySpec(b.price, spec)}</td>
                        <td className="mono">{formatQtyBySpec(b.qty, spec)}</td>
                        <td className="mono">{formatNotional(b.notional_usdt)}</td>
                      </tr>
                    ))}
                    {(analytics?.big_trades.length ?? 0) === 0 && (
                      <tr><td colSpan={5} className="sub">当前范围暂无 ≥ 10 万 USDT 大单。</td></tr>
                    )}
                  </tbody>
                </table>
              </Tabs.Content>

              <Tabs.Content value="top20">
                <table className="wb-table">
                  <thead><tr><th>#</th><th>时刻</th><th>方向</th><th>价格</th><th>名义额</th></tr></thead>
                  <tbody>
                    {(analytics?.top_trades ?? []).slice(0, 20).map((b, i) => (
                      <tr key={`${b.agg_trade_id}-${i}`}>
                        <td className="mono">{i + 1}</td>
                        <td className="mono">{formatNsShortTime(b.ts_ns, timezone)}</td>
                        <td className={b.buyer_is_maker ? "down" : "up"}>{b.buyer_is_maker ? "SELL" : "BUY"}</td>
                        <td className="mono">{formatPriceBySpec(b.price, spec)}</td>
                        <td className="mono">{formatNotional(b.notional_usdt)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </Tabs.Content>
            </Tabs.Root>
          </div>

          {/* Coverage Scrubber Bar */}
          <div className="scrubber-bar" data-testid="coverage-scrubber">
            <span className="sub">覆盖条</span>
            <div className="scrubber-track">
              {(timelineQuery.data?.sample_timestamps_ns ?? []).slice(0, 24).map((ts, i, arr) => (
                <div
                  key={`${ts}-${i}`}
                  className="scrubber-seg"
                  style={{ height: 10 }}
                  title={`点击定位到 ${formatNsTimestamp(ts, timezone)}`}
                  onClick={() => {
                    const nextTs = arr[i + 1] ?? timelineQuery.data?.max_ts_ns ?? null;
                    if (marketMode === "replay") {
                      void handleSeekTimestamp(ts);
                    } else if (nextTs) {
                      setWindow("custom", ts, nextTs);
                    }
                  }}
                />
              ))}
              {(timelineQuery.data?.sample_timestamps_ns?.length ?? 0) === 0 && (
                <div className="scrubber-seg empty" />
              )}
            </div>
            <span className="sub mono">
              {formatNsShortTime(timelineQuery.data?.min_ts_ns, timezone)} – {formatNsShortTime(timelineQuery.data?.max_ts_ns, timezone)}
            </span>
          </div>
        </div>

        {/* Right: Tabbed Panel (Orderbook / Trades / Liquidations / Stats) */}
        <aside className="card market-right" style={{ padding: 10 }}>
          <Tabs.Root defaultValue="orderbook" style={{ display: "flex", flexDirection: "column", height: "100%", minHeight: 0 }}>
            <Tabs.List className="tabs-list">
              <Tabs.Trigger className="tabs-trigger" value="orderbook">盘口</Tabs.Trigger>
              <Tabs.Trigger className="tabs-trigger" value="trades">逐笔</Tabs.Trigger>
              <Tabs.Trigger className="tabs-trigger" value="liq">强平</Tabs.Trigger>
              <Tabs.Trigger className="tabs-trigger" value="stats">统计</Tabs.Trigger>
            </Tabs.List>

            <Tabs.Content value="orderbook" style={{ flex: 1, overflowY: "auto" }}>
              {l2AsOf?.stale && l2AsOf.available_window_max_ns && (
                <div className="card" style={{ background: "var(--warn-bg)", borderColor: "var(--warn)", padding: 8, marginBottom: 8 }}>
                  <div className="sub" style={{ color: "var(--warn)" }}>{l2AsOf.message || "当前游标处盘口已过时"}</div>
                  <button
                    className="sm"
                    style={{ marginTop: 4 }}
                    data-testid="btn-jump-l2-window"
                    onClick={() => {
                      setMarketMode("replay");
                      void handleSeekTimestamp(l2AsOf.available_window_max_ns!);
                    }}
                  >
                    跳到最近可用盘口 ({formatNsShortTime(l2AsOf.available_window_max_ns, timezone)})
                  </button>
                </div>
              )}

              {l2PageQuery.data?.warning && (
                <div className="sub" style={{ color: "var(--warn)", marginBottom: 6 }} data-testid="l2-missing-exch-warning">
                  {l2PageQuery.data.warning}
                </div>
              )}

              {l2AsOf?.frame ? (
                <div className="col" data-testid="l2-orderbook-ladder">
                  <div className="sub mono">
                    UID {l2AsOf.frame.update_id} · 买一 {formatPriceBySpec(l2AsOf.frame.best_bid, spec)} / 卖一 {formatPriceBySpec(l2AsOf.frame.best_ask, spec)}
                  </div>
                  <table className="wb-table">
                    <thead><tr><th>档位</th><th>价格</th><th>数量</th></tr></thead>
                    <tbody>
                      {[...l2AsOf.frame.asks].slice(0, 5).reverse().map(([px, qty], i) => (
                        <tr key={`a-${i}`}>
                          <td className="down">卖 {Math.min(5, l2AsOf.frame!.asks.length) - i}</td>
                          <td className="mono down">{formatPriceBySpec(px, spec)}</td>
                          <td className="mono">{formatQtyBySpec(qty, spec)}</td>
                        </tr>
                      ))}
                      {l2AsOf.frame.bids.slice(0, 5).map(([px, qty], i) => (
                        <tr key={`b-${i}`}>
                          <td className="up">买 {i + 1}</td>
                          <td className="mono up">{formatPriceBySpec(px, spec)}</td>
                          <td className="mono">{formatQtyBySpec(qty, spec)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              ) : (
                <div className="sub">当前标的暂无已同步十档盘口帧。</div>
              )}

              {/* Long-window L2 pagination control (Doc 21 / 7,012+ tail frames) */}
              <div className="row" style={{ justifyContent: "space-between", marginTop: 10 }}>
                <span className="sub mono">
                  盘口帧分页：偏移 {l2Offset} / 共 {l2PageQuery.data?.total_frames_in_window ?? 0}
                </span>
                <div className="row">
                  <button className="sm" disabled={l2Offset === 0} onClick={() => setL2Offset(Math.max(0, l2Offset - 1000))}>前翻</button>
                  <button
                    className="sm"
                    data-testid="btn-l2-tail"
                    disabled={(l2PageQuery.data?.total_frames_in_window ?? 0) <= 50}
                    onClick={() => setL2Offset(Math.max(0, (l2PageQuery.data?.total_frames_in_window ?? 0) - 12))}
                  >
                    跳至尾页
                  </button>
                </div>
              </div>
            </Tabs.Content>

            <Tabs.Content value="trades" style={{ flex: 1, overflowY: "auto" }}>
              <table className="wb-table">
                <thead><tr><th>时刻</th><th>方向</th><th>价格</th><th>数量</th></tr></thead>
                <tbody>
                  {recentTrades.map((tr) => (
                    <tr key={tr.agg_trade_id}>
                      <td className="mono">{formatNsShortTime(tr.ts_ns, timezone)}</td>
                      <td className={tr.buyer_is_maker ? "down" : "up"}>{tr.buyer_is_maker ? "卖" : "买"}</td>
                      <td className="mono">{formatPriceBySpec(tr.price, spec)}</td>
                      <td className="mono">{formatQtyBySpec(tr.qty, spec)}</td>
                    </tr>
                  ))}
                  {recentTrades.length === 0 && <tr><td colSpan={4} className="sub">当前游标前暂无逐笔成交。</td></tr>}
                </tbody>
              </table>
            </Tabs.Content>

            <Tabs.Content value="liq" style={{ flex: 1, overflowY: "auto" }}>
              <div className="sub" style={{ marginBottom: 6 }}>
                已观测 {liquidations?.total_observed ?? 0} 笔 · 总额 {formatNotional(liquidations?.total_notional_usdt ?? 0)} USDT（按时间片观测快照，不等同全市场强平总量）
              </div>
              <table className="wb-table">
                <thead><tr><th>时刻</th><th>方向</th><th>价格</th><th>名义额</th></tr></thead>
                <tbody>
                  {(liquidations?.records ?? []).map((r, i) => (
                    <tr key={i}>
                      <td className="mono">{formatNsShortTime(r.ts_ns, timezone)}</td>
                      <td>{r.side}</td>
                      <td className="mono">{formatPriceBySpec(r.price, spec)}</td>
                      <td className="mono">{formatNotional(r.notional_usdt)}</td>
                    </tr>
                  ))}
                  {(liquidations?.records.length ?? 0) === 0 && <tr><td colSpan={4} className="sub">当前范围未观测到强平事件。</td></tr>}
                </tbody>
              </table>
            </Tabs.Content>

            <Tabs.Content value="stats" style={{ flex: 1, overflowY: "auto" }}>
              <div className="col">
                <div className="row" style={{ justifyContent: "space-between" }}><span className="sub">累计成交笔数</span><strong className="mono">{(analytics?.total_trades ?? 0).toLocaleString()}</strong></div>
                <div className="row" style={{ justifyContent: "space-between" }}><span className="sub">累计成交量</span><strong className="mono">{formatQtyBySpec(analytics?.total_volume ?? 0, spec)}</strong></div>
                <div className="row" style={{ justifyContent: "space-between" }}><span className="sub">最新 K 线 O/H/L/C</span><strong className="mono" data-testid="gold-ohlc">{bars[0] ? `${formatPriceBySpec(bars[0].open, spec)} / ${formatPriceBySpec(bars[0].high, spec)} / ${formatPriceBySpec(bars[0].low, spec)} / ${formatPriceBySpec(bars[0].close, spec)}` : "—"}</strong></div>
                <div className="row" style={{ justifyContent: "space-between" }}><span className="sub">快照查询耗时</span><strong className="mono">{(snap?.query_ms ?? 0).toFixed(1)} ms</strong></div>
              </div>
            </Tabs.Content>
          </Tabs.Root>
        </aside>
      </div>

      {/* Replay Bar (strictly ONLY shown in replay mode!) */}
      {marketMode === "replay" && (
        <ReplayBar
          totalSteps={timelineQuery.data?.total_steps ?? 0}
          stepIndex={replayStepIndex}
          cursorNs={replayCursorNs}
          timezone={timezone}
          gapTimestampsNs={timelineQuery.data?.gap_timestamps_ns ?? []}
          modalOpen={downloadWizardOpen || cmdPaletteOpen}
          onSeekStep={(i) => void handleSeekStep(i)}
          onSeekTimestamp={(ts) => void handleSeekTimestamp(ts)}
        />
      )}
    </div>
  );
};
