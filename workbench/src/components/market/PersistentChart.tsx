/**
 * Persistent TradingView Lightweight Charts v5.3.0 React component (M-WB2 2.4 / A1):
 * - Creates chart instance ONCE on mount; NEVER disposes on replay step, panel click, or toast!
 * - Uses incremental `series.update()` when stepping forward on the same series, preserving zoom & pan.
 * - Theme changes call `applyOptions` in place.
 * - Preserves Apache 2.0 `attributionLogo: true` (Invariant #7).
 */
import React, { useEffect, useRef } from "react";
import {
  CandlestickSeries,
  ColorType,
  CrosshairMode,
  HistogramSeries,
  LineSeries,
  createChart,
  type IChartApi,
  type ISeriesApi,
  type UTCTimestamp,
} from "lightweight-charts";
import { getChartPalette } from "../../theme";
import type { ResolvedTheme, SymbolSpecResponse, TradeKlineBar } from "../../types";

declare global {
  interface Window {
    __WB_CHART_CREATIONS__?: number;
  }
}

function nsToSec(nsStr: string): UTCTimestamp {
  try {
    return Number(BigInt(nsStr) / 1_000_000_000n) as UTCTimestamp;
  } catch {
    return 0 as UTCTimestamp;
  }
}

export interface PersistentChartProps {
  bars: TradeKlineBar[];
  theme: ResolvedTheme;
  spec?: SymbolSpecResponse | null;
  showVwap: boolean;
  seriesKey: string; // changes ONLY on market/symbol/interval/window change, NOT on replay step!
  heightPx?: number;
}

export const PersistentChart: React.FC<PersistentChartProps> = ({
  bars,
  theme,
  spec,
  showVwap,
  seriesKey,
  heightPx = 380,
}) => {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const candleRef = useRef<ISeriesApi<"Candlestick"> | null>(null);
  const volRef = useRef<ISeriesApi<"Histogram"> | null>(null);
  const vwapRef = useRef<ISeriesApi<"Line"> | null>(null);
  const prevSeriesKeyRef = useRef<string>("");
  const prevCountRef = useRef<number>(0);

  // Mount chart ONCE — never recreate on replay steps!
  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const pal = getChartPalette(theme);
    let ro: ResizeObserver | null = null;
    try {
      const chart = createChart(el, {
        width: Math.max(320, el.clientWidth || 760),
        height: Math.max(240, el.clientHeight || heightPx),
        layout: {
          background: { type: ColorType.Solid, color: pal.bg },
          textColor: pal.sub,
          attributionLogo: true,
        },
        grid: { vertLines: { color: pal.grid }, horzLines: { color: pal.grid } },
        rightPriceScale: { borderColor: pal.border },
        timeScale: { borderColor: pal.border, timeVisible: true, secondsVisible: true },
        crosshair: { mode: CrosshairMode.Normal },
      });

      const candle = chart.addSeries(CandlestickSeries, {
        upColor: pal.up,
        downColor: pal.down,
        wickUpColor: pal.up,
        wickDownColor: pal.down,
        borderUpColor: pal.up,
        borderDownColor: pal.down,
      });
      const vol = chart.addSeries(HistogramSeries, {
        priceFormat: { type: "volume" },
        priceScaleId: "vol",
      });
      chart.priceScale("vol").applyOptions({ scaleMargins: { top: 0.78, bottom: 0 } });
      const vwap = chart.addSeries(LineSeries, { color: pal.vwap, lineWidth: 1, title: "VWAP" });

      chartRef.current = chart;
      candleRef.current = candle;
      volRef.current = vol;
      vwapRef.current = vwap;
      window.__WB_CHART_CREATIONS__ = (window.__WB_CHART_CREATIONS__ ?? 0) + 1;

      if (typeof ResizeObserver !== "undefined") {
        ro = new ResizeObserver((entries) => {
          const rect = entries[0]?.contentRect;
          if (rect && rect.width > 100 && rect.height > 100) {
            chart.applyOptions({ width: Math.floor(rect.width), height: Math.floor(rect.height) });
          }
        });
        ro.observe(el);
      }
    } catch {
      // jsdom environment without HTML5 Canvas
    }

    return () => {
      ro?.disconnect();
      try {
        chartRef.current?.remove();
      } catch {
        // ignore
      }
      chartRef.current = null;
      candleRef.current = null;
      volRef.current = null;
      vwapRef.current = null;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // In-place theme update (never disposes or resets zoom!)
  useEffect(() => {
    const chart = chartRef.current;
    if (!chart) return;
    const pal = getChartPalette(theme);
    chart.applyOptions({
      layout: { background: { type: ColorType.Solid, color: pal.bg }, textColor: pal.sub },
      grid: { vertLines: { color: pal.grid }, horzLines: { color: pal.grid } },
      rightPriceScale: { borderColor: pal.border },
      timeScale: { borderColor: pal.border },
    });
    candleRef.current?.applyOptions({
      upColor: pal.up,
      downColor: pal.down,
      wickUpColor: pal.up,
      wickDownColor: pal.down,
      borderUpColor: pal.up,
      borderDownColor: pal.down,
    });
    vwapRef.current?.applyOptions({ color: pal.vwap });
  }, [theme]);

  // Apply tick-size priceFormat in place
  useEffect(() => {
    if (!candleRef.current || !spec) return;
    const minMove = Number(spec.tick_size) || 0.01;
    candleRef.current.applyOptions({
      priceFormat: { type: "price", precision: spec.price_precision, minMove },
    });
  }, [spec]);

  // Update data: incremental `series.update` on forward replay step, `setData` on context change
  useEffect(() => {
    const candle = candleRef.current;
    const vol = volRef.current;
    const vwap = vwapRef.current;
    if (!candle || !vol || !vwap) return;

    const pal = getChartPalette(theme);
    const sameSeries = prevSeriesKeyRef.current === seriesKey;

    if (sameSeries && bars.length > 0 && bars.length >= prevCountRef.current && bars.length - prevCountRef.current <= 1 && prevCountRef.current > 0) {
      const last = bars[bars.length - 1];
      const sec = nsToSec(last.open_ts_ns);
      candle.update({ time: sec, open: last.open, high: last.high, low: last.low, close: last.close });
      vol.update({ time: sec, value: last.volume, color: last.close >= last.open ? `${pal.up}66` : `${pal.down}66` });
      if (showVwap && last.vwap) vwap.update({ time: sec, value: last.vwap });
      prevCountRef.current = bars.length;
      return;
    }

    const cData = bars.map((b) => ({
      time: nsToSec(b.open_ts_ns),
      open: b.open,
      high: b.high,
      low: b.low,
      close: b.close,
    }));
    const vData = bars.map((b) => ({
      time: nsToSec(b.open_ts_ns),
      value: b.volume,
      color: b.close >= b.open ? `${pal.up}66` : `${pal.down}66`,
    }));
    const vwData = showVwap
      ? bars.filter((b) => Number.isFinite(b.vwap) && b.vwap > 0).map((b) => ({ time: nsToSec(b.open_ts_ns), value: b.vwap }))
      : [];

    candle.setData(cData);
    vol.setData(vData);
    vwap.setData(vwData);

    if (!sameSeries) {
      chartRef.current?.timeScale().fitContent();
    }
    prevSeriesKeyRef.current = seriesKey;
    prevCountRef.current = bars.length;
  }, [bars, showVwap, seriesKey, theme]);

  return (
    <div
      ref={containerRef}
      data-testid="persistent-main-chart"
      style={{ width: "100%", height: "100%", minHeight: 240, position: "relative" }}
    />
  );
};
