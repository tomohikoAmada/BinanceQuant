/**
 * TradingView Lightweight Charts (v5.3.0, Apache 2.0) adapter for M-NT4.6 Market Overview & Causal Replay.
 *
 * Strictly consumes pre-filtered causal slices (`selection + viewMode + visibleAt + series`).
 * Supports in-place theme switching (`applyTheme`) without resetting zoom, cursor, or open dialogs.
 */

import {
  CandlestickSeries,
  ColorType,
  CrosshairMode,
  HistogramSeries,
  LineSeries,
  createChart,
  type CandlestickData,
  type HistogramData,
  type IChartApi,
  type ISeriesApi,
  type LineData,
  type UTCTimestamp,
} from "lightweight-charts";

import { getChartPalette } from "./theme";
import type {
  BigTradeRecord,
  L2FrameRecord,
  ReplayBarPoint,
  ReplayTrackMode,
  ResolvedTheme,
  TimezoneMode,
  TradeKlineBar,
} from "./types";

function nsToUtcSec(nsStr: string): UTCTimestamp {
  try {
    return Number(BigInt(nsStr) / 1_000_000_000n) as UTCTimestamp;
  } catch {
    return 0 as UTCTimestamp;
  }
}

export interface MainChartHoverInfo {
  timeSec: number;
  bar?: TradeKlineBar;
  quote?: ReplayBarPoint;
}

export class WorkbenchChartController {
  private mainContainer: HTMLElement | null = null;
  private flowContainer: HTMLElement | null = null;
  private mainChart: IChartApi | null = null;
  private flowChart: IChartApi | null = null;
  private candleSeries: ISeriesApi<"Candlestick"> | null = null;
  private volumeSeries: ISeriesApi<"Histogram"> | null = null;
  private vwapSeries: ISeriesApi<"Line"> | null = null;
  private midSeries: ISeriesApi<"Line"> | null = null;
  private compareSeries: ISeriesApi<"Line"> | null = null;
  private takerHistSeries: ISeriesApi<"Histogram"> | null = null;
  private cumFlowSeries: ISeriesApi<"Line"> | null = null;
  private barsBySec = new Map<number, TradeKlineBar>();
  private quotesBySec = new Map<number, ReplayBarPoint>();
  private theme: ResolvedTheme = "light";
  private lastDataSig = "";
  private onHover: ((info: MainChartHoverInfo | null) => void) | null = null;
  private resizeObserver: ResizeObserver | null = null;

  public mount(
    mainEl: HTMLElement,
    flowEl: HTMLElement | null,
    theme: ResolvedTheme,
    onHover?: (info: MainChartHoverInfo | null) => void,
  ): void {
    this.theme = theme;
    this.onHover = onHover ?? null;

    if (this.mainContainer === mainEl && this.flowContainer === flowEl && this.mainChart) {
      this.applyTheme(theme);
      return;
    }
    this.dispose();
    this.mainContainer = mainEl;
    this.flowContainer = flowEl;

    const pal = getChartPalette(theme);
    const width = Math.max(320, mainEl.clientWidth || 720);
    const height = Math.max(240, mainEl.clientHeight || 320);

    this.mainChart = createChart(mainEl, {
      width,
      height,
      layout: {
        background: { type: ColorType.Solid, color: pal.bg },
        textColor: pal.sub,
        attributionLogo: true,
      },
      grid: {
        vertLines: { color: pal.grid },
        horzLines: { color: pal.grid },
      },
      rightPriceScale: { borderColor: pal.border },
      timeScale: {
        borderColor: pal.border,
        timeVisible: true,
        secondsVisible: true,
      },
      crosshair: { mode: CrosshairMode.Normal },
    });

    this.candleSeries = this.mainChart.addSeries(CandlestickSeries, {
      upColor: pal.up,
      downColor: pal.down,
      wickUpColor: pal.up,
      wickDownColor: pal.down,
      borderUpColor: pal.up,
      borderDownColor: pal.down,
    });
    this.volumeSeries = this.mainChart.addSeries(HistogramSeries, {
      priceFormat: { type: "volume" },
      priceScaleId: "vol",
    });
    this.mainChart.priceScale("vol").applyOptions({
      scaleMargins: { top: 0.8, bottom: 0 },
    });
    this.vwapSeries = this.mainChart.addSeries(LineSeries, {
      color: pal.vwap,
      lineWidth: 2,
      priceLineVisible: false,
      lastValueVisible: false,
    });
    this.midSeries = this.mainChart.addSeries(LineSeries, {
      color: pal.accent,
      lineWidth: 2,
      priceLineVisible: true,
    });
    this.compareSeries = this.mainChart.addSeries(LineSeries, {
      color: pal.compare,
      lineWidth: 2,
      priceScaleId: "left",
      priceLineVisible: false,
    });

    this.mainChart.subscribeCrosshairMove((param) => {
      if (!this.onHover) return;
      if (!param.time || typeof param.time !== "number") {
        this.onHover(null);
        return;
      }
      this.onHover({
        timeSec: param.time,
        bar: this.barsBySec.get(param.time),
        quote: this.quotesBySec.get(param.time),
      });
    });

    if (flowEl) {
      const fw = Math.max(320, flowEl.clientWidth || width);
      const fh = Math.max(120, flowEl.clientHeight || 150);
      this.flowChart = createChart(flowEl, {
        width: fw,
        height: fh,
        layout: {
          background: { type: ColorType.Solid, color: pal.bg },
          textColor: pal.sub,
          attributionLogo: false,
        },
        grid: {
          vertLines: { color: pal.grid },
          horzLines: { color: pal.grid },
        },
        rightPriceScale: { borderColor: pal.border },
        timeScale: {
          borderColor: pal.border,
          timeVisible: true,
          secondsVisible: false,
        },
        crosshair: { mode: CrosshairMode.Normal },
      });
      this.takerHistSeries = this.flowChart.addSeries(HistogramSeries, {
        priceLineVisible: false,
      });
      this.cumFlowSeries = this.flowChart.addSeries(LineSeries, {
        color: pal.accent,
        lineWidth: 2,
        priceScaleId: "left",
        priceLineVisible: false,
      });
      this.flowChart.priceScale("left").applyOptions({
        visible: true,
        borderColor: pal.border,
      });

      // Keep main and taker flow time scales synchronized
      this.mainChart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
        if (range && this.flowChart) {
          this.flowChart.timeScale().setVisibleLogicalRange(range);
        }
      });
    }

    if (typeof ResizeObserver !== "undefined") {
      this.resizeObserver = new ResizeObserver(() => {
        if (this.mainChart && this.mainContainer) {
          this.mainChart.applyOptions({
            width: Math.max(280, this.mainContainer.clientWidth),
          });
        }
        if (this.flowChart && this.flowContainer) {
          this.flowChart.applyOptions({
            width: Math.max(280, this.flowContainer.clientWidth),
          });
        }
      });
      this.resizeObserver.observe(mainEl);
    }
  }

  public applyTheme(theme: ResolvedTheme): void {
    this.theme = theme;
    const pal = getChartPalette(theme);
    if (this.mainChart) {
      this.mainChart.applyOptions({
        layout: {
          background: { type: ColorType.Solid, color: pal.bg },
          textColor: pal.sub,
        },
        grid: {
          vertLines: { color: pal.grid },
          horzLines: { color: pal.grid },
        },
        rightPriceScale: { borderColor: pal.border },
        timeScale: { borderColor: pal.border },
      });
    }
    this.candleSeries?.applyOptions({
      upColor: pal.up,
      downColor: pal.down,
      wickUpColor: pal.up,
      wickDownColor: pal.down,
      borderUpColor: pal.up,
      borderDownColor: pal.down,
    });
    this.vwapSeries?.applyOptions({ color: pal.vwap });
    this.midSeries?.applyOptions({ color: pal.accent });
    this.compareSeries?.applyOptions({ color: pal.compare });

    if (this.flowChart) {
      this.flowChart.applyOptions({
        layout: {
          background: { type: ColorType.Solid, color: pal.bg },
          textColor: pal.sub,
        },
        grid: {
          vertLines: { color: pal.grid },
          horzLines: { color: pal.grid },
        },
        rightPriceScale: { borderColor: pal.border },
        leftPriceScale: { borderColor: pal.border },
        timeScale: { borderColor: pal.border },
      });
    }
    this.cumFlowSeries?.applyOptions({ color: pal.accent });
  }

  public updateData(params: {
    trackMode: ReplayTrackMode;
    clockMode?: "strategy_visible" | "exchange_diagnostic";
    bars: TradeKlineBar[];
    quotes: ReplayBarPoint[];
    l2Frames: L2FrameRecord[];
    comparePoints: ReplayBarPoint[];
    showVwap: boolean;
    fitContent: boolean;
  }): void {
    if (!this.mainChart) return;
    const pal = getChartPalette(this.theme);
    this.barsBySec.clear();
    this.quotesBySec.clear();

    const sig = `${params.trackMode}|${params.bars.length}|${params.quotes.length}|${params.l2Frames.length}|${params.comparePoints.length}|${params.bars[params.bars.length - 1]?.close ?? ""}|${params.bars[params.bars.length - 1]?.trade_count ?? ""}`;

    if (params.trackMode === "trade_klines") {
      const candles: CandlestickData<UTCTimestamp>[] = [];
      const vols: HistogramData<UTCTimestamp>[] = [];
      const vwaps: LineData<UTCTimestamp>[] = [];
      const takerHist: HistogramData<UTCTimestamp>[] = [];
      const cumLine: LineData<UTCTimestamp>[] = [];
      let cumNet = 0;

      for (const b of params.bars) {
        const sec = nsToUtcSec(b.open_ts_ns);
        this.barsBySec.set(sec, b);
        candles.push({
          time: sec,
          open: b.open,
          high: b.high,
          low: b.low,
          close: b.close,
        });
        vols.push({
          time: sec,
          value: b.volume,
          color: b.close >= b.open ? `${pal.up}88` : `${pal.down}88`,
        });
        if (params.showVwap && Number.isFinite(b.vwap) && b.vwap > 0) {
          vwaps.push({ time: sec, value: b.vwap });
        }
        const netFlow = (b.buy_notional ?? 0) - (b.sell_notional ?? 0);
        cumNet += netFlow;
        takerHist.push({
          time: sec,
          value: netFlow,
          color: netFlow >= 0 ? `${pal.up}cc` : `${pal.down}cc`,
        });
        cumLine.push({ time: sec, value: cumNet });
      }

      this.candleSeries?.setData(candles);
      this.volumeSeries?.setData(vols);
      this.vwapSeries?.setData(vwaps);
      this.midSeries?.setData([]);
      this.takerHistSeries?.setData(takerHist);
      this.cumFlowSeries?.setData(cumLine);
    } else {
      // Quote mid or L2 mid line (strictly zero trade volume!)
      const dedupLine = new Map<number, LineData<UTCTimestamp>>();
      if (params.trackMode === "l2_orderbook" && params.l2Frames.length) {
        const useExch = params.clockMode === "exchange_diagnostic";
        for (const f of params.l2Frames) {
          const tsStr = useExch ? f.exch_ts_ns : f.ts_ns;
          if (!tsStr) continue;
          const sec = nsToUtcSec(tsStr);
          dedupLine.set(sec, { time: sec, value: f.mid });
        }
      } else {
        for (const p of params.quotes) {
          const sec = nsToUtcSec(p.last_ts_ns || p.ts_ns);
          this.quotesBySec.set(sec, p);
          dedupLine.set(sec, { time: sec, value: p.close });
        }
      }
      const linePts = Array.from(dedupLine.entries())
        .sort((a, b) => a[0] - b[0])
        .map(([, v]) => v);

      this.candleSeries?.setData([]);
      this.volumeSeries?.setData([]);
      this.vwapSeries?.setData([]);
      this.midSeries?.setData(linePts);
      this.takerHistSeries?.setData([]);
      this.cumFlowSeries?.setData([]);
    }

    // Cross-symbol comparison aligned to common visible baseline (% relative return)
    if (params.comparePoints.length > 0) {
      const basePx = params.comparePoints[0].close || 1;
      const cmpMap = new Map<number, LineData<UTCTimestamp>>();
      for (const cp of params.comparePoints) {
        const sec = nsToUtcSec(cp.last_ts_ns || cp.ts_ns);
        cmpMap.set(sec, { time: sec, value: ((cp.close / basePx) - 1) * 100 });
      }
      const cmpData = Array.from(cmpMap.entries())
        .sort((a, b) => a[0] - b[0])
        .map(([, v]) => v);
      this.mainChart.priceScale("left").applyOptions({ visible: true, borderColor: getChartPalette(this.theme).border });
      this.compareSeries?.setData(cmpData);
    } else {
      this.mainChart.priceScale("left").applyOptions({ visible: false });
      this.compareSeries?.setData([]);
    }

    if (params.fitContent && sig !== this.lastDataSig) {
      this.mainChart.timeScale().fitContent();
      this.flowChart?.timeScale().fitContent();
    }
    this.lastDataSig = sig;
  }

  public dispose(): void {
    this.resizeObserver?.disconnect();
    this.resizeObserver = null;
    this.mainChart?.remove();
    this.flowChart?.remove();
    this.mainChart = null;
    this.flowChart = null;
    this.candleSeries = null;
    this.volumeSeries = null;
    this.vwapSeries = null;
    this.midSeries = null;
    this.compareSeries = null;
    this.takerHistSeries = null;
    this.cumFlowSeries = null;
    this.mainContainer = null;
    this.flowContainer = null;
    this.lastDataSig = "";
  }
}

/**
 * Renders the Big Trades scatter chart (price vs exact trade time, ▲ Buy / ▼ Sell, area scaled by USDT notional).
 */
export function renderBigTradesScatter(
  canvas: HTMLCanvasElement,
  trades: BigTradeRecord[],
  theme: ResolvedTheme,
  tz: TimezoneMode,
): void {
  const ctx = canvas.getContext("2d");
  if (!ctx) return;
  const pal = getChartPalette(theme);
  const dpr = Math.max(1, window.devicePixelRatio || 1);
  const rect = canvas.getBoundingClientRect();
  const w = Math.max(320, Math.floor(rect.width || 640));
  const h = Math.max(150, Math.floor(rect.height || 180));
  if (canvas.width !== Math.floor(w * dpr) || canvas.height !== Math.floor(h * dpr)) {
    canvas.width = Math.floor(w * dpr);
    canvas.height = Math.floor(h * dpr);
  }
  ctx.save();
  ctx.scale(dpr, dpr);
  ctx.fillStyle = pal.bg;
  ctx.fillRect(0, 0, w, h);

  if (!trades.length) {
    ctx.fillStyle = pal.sub;
    ctx.font = "12px -apple-system, BlinkMacSystemFont, 'PingFang SC', sans-serif";
    ctx.textAlign = "center";
    ctx.fillText("当前可见范围内无满足阈值的大额聚合成交", w / 2, h / 2);
    ctx.restore();
    return;
  }

  const padL = 68;
  const padR = 16;
  const padT = 14;
  const padB = 24;
  const plotW = Math.max(40, w - padL - padR);
  const plotH = Math.max(40, h - padT - padB);

  let minT = BigInt(trades[0].exch_ts_ns || trades[0].ts_ns);
  let maxT = minT;
  let minP = Infinity;
  let maxP = -Infinity;
  let maxNot = 1;
  for (const t of trades) {
    const bt = BigInt(t.exch_ts_ns || t.ts_ns);
    if (bt < minT) minT = bt;
    if (bt > maxT) maxT = bt;
    if (t.price < minP) minP = t.price;
    if (t.price > maxP) maxP = t.price;
    if (t.notional_usdt > maxNot) maxNot = t.notional_usdt;
  }
  const spanT = Number(maxT > minT ? maxT - minT : 1n);
  const pPad = Math.max(0.5, (maxP - minP) * 0.08);
  minP -= pPad;
  maxP += pPad;
  const spanP = Math.max(1e-6, maxP - minP);

  // Horizontal grid lines + price labels
  ctx.strokeStyle = pal.grid;
  ctx.fillStyle = pal.sub;
  ctx.font = "11px ui-monospace, Menlo, Consolas, monospace";
  ctx.textAlign = "right";
  for (let i = 0; i <= 3; i++) {
    const y = padT + (plotH * i) / 3;
    const pVal = maxP - (spanP * i) / 3;
    ctx.beginPath();
    ctx.moveTo(padL, y);
    ctx.lineTo(w - padR, y);
    ctx.stroke();
    ctx.fillText(pVal.toFixed(2), padL - 6, y + 4);
  }

  // Time labels
  ctx.textAlign = "left";
  const fmtSec = (nsBig: bigint) => {
    const d = new Date(Number(nsBig / 1_000_000n));
    const pad = (n: number) => String(n).padStart(2, "0");
    return tz === "UTC"
      ? `${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}:${pad(d.getUTCSeconds())} UTC`
      : `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
  };
  ctx.fillText(fmtSec(minT), padL, h - 6);
  ctx.textAlign = "right";
  ctx.fillText(fmtSec(maxT), w - padR, h - 6);

  // Plot bubbles (▲ for active Buy, ▼ for active Sell — distinguishable even in grayscale!)
  for (const t of trades) {
    const bt = BigInt(t.exch_ts_ns || t.ts_ns);
    const x = padL + (Number(bt - minT) / spanT) * plotW;
    const y = padT + ((maxP - t.price) / spanP) * plotH;
    const r = 3.5 + Math.sqrt(Math.max(0, t.notional_usdt / maxNot)) * 8.5;
    const isBuy = !t.buyer_is_maker;
    ctx.fillStyle = isBuy ? `${pal.up}aa` : `${pal.down}aa`;
    ctx.strokeStyle = isBuy ? pal.up : pal.down;
    ctx.lineWidth = 1;
    ctx.beginPath();
    if (isBuy) {
      ctx.moveTo(x, y - r);
      ctx.lineTo(x + r * 0.9, y + r * 0.75);
      ctx.lineTo(x - r * 0.9, y + r * 0.75);
    } else {
      ctx.moveTo(x, y + r);
      ctx.lineTo(x + r * 0.9, y - r * 0.75);
      ctx.lineTo(x - r * 0.9, y - r * 0.75);
    }
    ctx.closePath();
    ctx.fill();
    ctx.stroke();
  }
  ctx.restore();
}
