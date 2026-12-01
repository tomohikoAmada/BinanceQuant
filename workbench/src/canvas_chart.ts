import { ZH } from "./i18n";
import type {
  ChartWindowResponse,
  ClockMode,
  ReplayTrackMode,
  TimezoneMode,
  TradeKlinesResponse,
} from "./types";
import { formatNsShortTime, formatNsTimestamp } from "./types";

export interface CanvasRenderOptions {
  trackMode: ReplayTrackMode;
  quoteData: ChartWindowResponse | null;
  klineData: TradeKlinesResponse | null;
  compareData?: ChartWindowResponse | null;
  clockMode: ClockMode;
  timezone: TimezoneMode;
  hoverXRatio: number | null;
  playbackCutoffNs: string | null;
}

function parseNsBig(s: string | null | undefined): bigint | null {
  if (!s || s === "0") return null;
  try {
    return BigInt(s);
  } catch {
    return null;
  }
}

function drawHatchRect(ctx: CanvasRenderingContext2D, x: number, y: number, w: number, h: number): void {
  ctx.save();
  ctx.beginPath();
  ctx.rect(x, y, w, h);
  ctx.clip();
  ctx.strokeStyle = "rgba(248, 113, 113, 0.55)";
  ctx.lineWidth = 1;
  for (let dx = -h; dx < w + h; dx += 6) {
    ctx.beginPath();
    ctx.moveTo(x + dx, y + h);
    ctx.lineTo(x + dx + h, y);
    ctx.stroke();
  }
  ctx.restore();
}

export function renderReplayCanvas(canvas: HTMLCanvasElement, opts: CanvasRenderOptions): void {
  const ctx = canvas.getContext("2d");
  if (!ctx) return;

  const dpr = window.devicePixelRatio || 1;
  const cssW = canvas.clientWidth || 920;
  const cssH = canvas.clientHeight || 360;
  if (canvas.width !== Math.floor(cssW * dpr) || canvas.height !== Math.floor(cssH * dpr)) {
    canvas.width = Math.floor(cssW * dpr);
    canvas.height = Math.floor(cssH * dpr);
  }
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

  ctx.fillStyle = "#080c12";
  ctx.fillRect(0, 0, cssW, cssH);

  const cutoffBig = parseNsBig(opts.playbackCutoffNs);
  const padL = 74;
  const padR = 54;
  const padT = 32;
  const padB = 56;
  const plotW = Math.max(40, cssW - padL - padR);
  const hasVolumeBand = opts.trackMode === "trade_klines";
  const volH = hasVolumeBand ? 54 : 0;
  const priceH = Math.max(90, cssH - padT - padB - volH - 18);
  const volY = padT + priceH + 8;
  const qualY = volY + volH + 8;

  // -------------------------------------------------------------------------
  // MODE A: Real Trade K-Lines (OHLCV candlesticks + volume bars)
  // -------------------------------------------------------------------------
  if (opts.trackMode === "trade_klines") {
    const kd = opts.klineData;
    const allBars = kd?.bars ?? [];
    if (!kd || !allBars.length) {
      ctx.fillStyle = "#94a3b8";
      ctx.font = "13px -apple-system, BlinkMacSystemFont, sans-serif";
      ctx.fillText(
        "当前窗口暂无真实成交 K 线数据。请在“数据与下载”导入真实成交 JSONL，或点击“重建索引”。",
        24,
        cssH / 2,
      );
      return;
    }

    const visibleBars = cutoffBig !== null
      ? allBars.filter((b) => (parseNsBig(b.open_ts_ns) ?? 0n) <= cutoffBig)
      : allBars;

    if (!visibleBars.length) {
      ctx.fillStyle = "#94a3b8";
      ctx.font = "13px -apple-system, BlinkMacSystemFont, sans-serif";
      ctx.fillText("回放游标之前暂无成交 K 线。", 24, cssH / 2);
      return;
    }

    const t0Big = parseNsBig(visibleBars[0].open_ts_ns) ?? 0n;
    const t1Big = parseNsBig(visibleBars[visibleBars.length - 1].close_ts_ns) ?? t0Big + 60_000_000_000n;
    const spanNs = Number(t1Big > t0Big ? t1Big - t0Big : 1n);

    let minP = Infinity;
    let maxP = -Infinity;
    let maxVol = 0;
    for (const b of visibleBars) {
      if (b.low < minP) minP = b.low;
      if (b.high > maxP) maxP = b.high;
      if (b.volume > maxVol) maxVol = b.volume;
    }
    const margin = (maxP - minP) * 0.08 || 1;
    minP -= margin;
    maxP += margin;
    if (maxVol <= 0) maxVol = 1;

    // True UTC nanosecond X-axis mapping (NEVER array index!)
    const xOfNs = (ns: bigint) => padL + (Number(ns - t0Big) / spanNs) * plotW;
    const yOf = (px: number) => padT + ((maxP - px) / (maxP - minP)) * priceH;

    // Header legend
    ctx.fillStyle = "#cbd5e1";
    ctx.font = "11px ui-monospace, SFMono-Regular, Menlo, monospace";
    ctx.fillText(
      `${kd.market}:${kd.symbol} | ${ZH.trackModes.trade_klines}（成交聚合）| ${ZH.clock[opts.clockMode]} | K线=${visibleBars.length} 成交=${kd.total_trades_in_window} 量=${kd.total_volume.toFixed(3)}`,
      padL,
      19,
    );

    // Horizontal grid + Y labels
    ctx.strokeStyle = "rgba(38, 50, 72, 0.55)";
    ctx.lineWidth = 1;
    for (let g = 0; g <= 4; g++) {
      const val = minP + ((maxP - minP) * g) / 4;
      const y = yOf(val);
      ctx.beginPath();
      ctx.moveTo(padL, y);
      ctx.lineTo(cssW - padR, y);
      ctx.stroke();
      ctx.fillStyle = "#94a3b8";
      ctx.fillText(val.toFixed(2), 6, y + 4);
    }

    // Draw candles & volume bars at true timestamp positions
    for (const bar of visibleBars) {
      const oNs = parseNsBig(bar.open_ts_ns) ?? t0Big;
      const cNs = parseNsBig(bar.close_ts_ns) ?? oNs + 60_000_000_000n;
      const xL = xOfNs(oNs);
      const xR = xOfNs(cNs);
      const xMid = 0.5 * (xL + xR);
      const bodyW = Math.max(2, (xR - xL) * 0.7);

      const isUp = bar.close >= bar.open;
      const color = isUp ? "#22c55e" : "#ef4444";

      // Wick
      ctx.strokeStyle = color;
      ctx.lineWidth = 1.2;
      ctx.beginPath();
      ctx.moveTo(xMid, yOf(bar.high));
      ctx.lineTo(xMid, yOf(bar.low));
      ctx.stroke();

      // Body (hollow + dashed border when is_forming === true!)
      const yTop = yOf(Math.max(bar.open, bar.close));
      const yBot = yOf(Math.min(bar.open, bar.close));
      const bH = Math.max(1.5, yBot - yTop);
      if (bar.is_forming) {
        ctx.save();
        ctx.strokeStyle = "#f0b90b";
        ctx.setLineDash([3, 2]);
        ctx.strokeRect(xMid - bodyW / 2, yTop, bodyW, bH);
        ctx.restore();
      } else {
        ctx.fillStyle = color;
        ctx.fillRect(xMid - bodyW / 2, yTop, bodyW, bH);
      }

      // Volume bar
      const vh = (bar.volume / maxVol) * (volH - 6);
      ctx.fillStyle = isUp ? "rgba(34, 197, 94, 0.45)" : "rgba(239, 68, 68, 0.45)";
      ctx.fillRect(xMid - bodyW / 2, volY + volH - vh, bodyW, vh);
    }

    // Time axis labels (true UTC/Local timestamps)
    ctx.fillStyle = "#94a3b8";
    ctx.fillText("成交量", 8, volY + 14);
    for (let t = 0; t <= 4; t++) {
      const ns = t0Big + BigInt(Math.floor((spanNs * t) / 4));
      const x = padL + (plotW * t) / 4;
      ctx.fillText(formatNsShortTime(ns.toString(), opts.timezone), Math.max(padL, x - 26), qualY + 18);
    }

    // Playback cutoff vertical line
    if (cutoffBig !== null && cutoffBig >= t0Big && cutoffBig <= t1Big) {
      const cx = xOfNs(cutoffBig);
      ctx.strokeStyle = "#38bdf8";
      ctx.lineWidth = 1.5;
      ctx.beginPath();
      ctx.moveTo(cx, padT);
      ctx.lineTo(cx, volY + volH);
      ctx.stroke();
      ctx.fillStyle = "#38bdf8";
      ctx.fillText("回放游标 T", Math.min(cx + 4, cssW - 110), padT + 12);
    }

    // Hover crosshair (distinct from playback cutoff!)
    if (opts.hoverXRatio !== null && opts.hoverXRatio >= 0 && opts.hoverXRatio <= 1) {
      const hoverNs = t0Big + BigInt(Math.floor(opts.hoverXRatio * spanNs));
      let nearest = visibleBars[0];
      let bestDist = Infinity;
      for (const b of visibleBars) {
        const midB = ((parseNsBig(b.open_ts_ns) ?? t0Big) + (parseNsBig(b.close_ts_ns) ?? t0Big)) / 2n;
        const dist = Math.abs(Number(midB - hoverNs));
        if (dist < bestDist) {
          bestDist = dist;
          nearest = b;
        }
      }
      const hx = xOfNs(((parseNsBig(nearest.open_ts_ns) ?? t0Big) + (parseNsBig(nearest.close_ts_ns) ?? t0Big)) / 2n);
      ctx.strokeStyle = "rgba(240, 185, 11, 0.75)";
      ctx.setLineDash([4, 3]);
      ctx.beginPath();
      ctx.moveTo(hx, padT);
      ctx.lineTo(hx, volY + volH);
      ctx.stroke();
      ctx.setLineDash([]);

      const boxX = Math.min(hx + 8, cssW - 316);
      ctx.fillStyle = "#0f172a";
      ctx.strokeStyle = "#f0b90b";
      ctx.fillRect(boxX, padT + 4, 308, 68);
      ctx.strokeRect(boxX, padT + 4, 308, 68);
      ctx.fillStyle = "#f8fafc";
      ctx.fillText(`${formatNsTimestamp(nearest.open_ts_ns, opts.timezone)}`, boxX + 8, padT + 19);
      ctx.fillText(
        `开=${nearest.open.toFixed(2)} 高=${nearest.high.toFixed(2)} 低=${nearest.low.toFixed(2)} 收=${nearest.close.toFixed(2)}`,
        boxX + 8,
        padT + 35,
      );
      ctx.fillText(
        `量=${nearest.volume.toFixed(4)} 笔数=${nearest.trade_count} ${nearest.is_forming ? "[形成中]" : "[已收口]"}`,
        boxX + 8,
        padT + 51,
      );
      ctx.fillStyle = "#94a3b8";
      ctx.fillText(`来源=${nearest.source}`, boxX + 8, padT + 65);
    }
    return;
  }

  // -------------------------------------------------------------------------
  // MODE B: Quote Mid Track / L2 Orderbook Top-of-Book Curve (True UTC X-Axis)
  // -------------------------------------------------------------------------
  const qd = opts.quoteData;
  const allPts = qd?.points ?? [];
  if (!qd || !allPts.length) {
    ctx.fillStyle = "#94a3b8";
    ctx.font = "13px -apple-system, BlinkMacSystemFont, sans-serif";
    ctx.fillText(
      qd?.status === "LEGACY_REBUILD_REQUIRED"
        ? "检测到旧版索引，已拒绝读取。请在“数据与下载”从真实原档重新导入。"
        : "当前窗口暂无真实行情数据。请在“数据与下载”导入真实盘口/报价 JSONL 文件。",
      24,
      cssH / 2,
    );
    return;
  }

  // Strictly enforce playback prefix cutoff T: hide points after cutoffBig!
  const pts = cutoffBig !== null
    ? allPts.filter((p) => (parseNsBig(p.ts_ns) ?? 0n) <= cutoffBig)
    : allPts;

  if (!pts.length) {
    ctx.fillStyle = "#94a3b8";
    ctx.font = "13px -apple-system, BlinkMacSystemFont, sans-serif";
    ctx.fillText("回放游标 T 之前暂无可见行情点。", 24, cssH / 2);
    return;
  }

  const fullT0 = parseNsBig(allPts[0].ts_ns) ?? 0n;
  const fullT1 = parseNsBig(allPts[allPts.length - 1].last_ts_ns || allPts[allPts.length - 1].ts_ns) ?? fullT0 + 1n;
  const spanNs = Number(fullT1 > fullT0 ? fullT1 - fullT0 : 1n);

  let minP = Infinity;
  let maxP = -Infinity;
  for (const p of pts) {
    if (p.health === 1) {
      if (p.low < minP) minP = p.low;
      if (p.high > maxP) maxP = p.high;
    }
  }
  if (!Number.isFinite(minP) || !Number.isFinite(maxP) || maxP <= minP) {
    minP = pts[0].close - 1;
    maxP = pts[0].close + 1;
  }
  const margin = (maxP - minP) * 0.08 || 0.5;
  minP -= margin;
  maxP += margin;

  // True UTC nanosecond X-axis (NEVER index!)
  const xOfNs = (ns: bigint) => padL + (Number(ns - fullT0) / spanNs) * plotW;
  const yOf = (px: number) => padT + ((maxP - px) / (maxP - minP)) * priceH;

  // Header legend
  ctx.fillStyle = "#cbd5e1";
  ctx.font = "11px ui-monospace, SFMono-Regular, Menlo, monospace";
  ctx.fillText(
    `${qd.market}:${qd.symbol} | ${ZH.trackModes[opts.trackMode]}（无成交量）| ${ZH.clock[opts.clockMode]} | 可见桶=${pts.length}/${allPts.length} 查询=${qd.query_ms.toFixed(1)}ms`,
    padL,
    19,
  );

  // Horizontal grid + Y labels
  ctx.strokeStyle = "rgba(38, 50, 72, 0.55)";
  ctx.lineWidth = 1;
  for (let g = 0; g <= 4; g++) {
    const val = minP + ((maxP - minP) * g) / 4;
    const y = yOf(val);
    ctx.beginPath();
    ctx.moveTo(padL, y);
    ctx.lineTo(cssW - padR, y);
    ctx.stroke();
    ctx.fillStyle = "#94a3b8";
    ctx.fillText(val.toFixed(2), 6, y + 4);
  }

  // Mute future region (> T) visually when playback cutoff is active
  if (cutoffBig !== null && cutoffBig < fullT1) {
    const cx = xOfNs(cutoffBig);
    ctx.fillStyle = "rgba(15, 23, 42, 0.62)";
    ctx.fillRect(cx, padT, Math.max(0, cssW - padR - cx), priceH);
  }

  // Highlight GAP intervals with both color + hatch pattern
  for (let i = 0; i < pts.length; i++) {
    if (pts[i].health !== 1) {
      const x = xOfNs(parseNsBig(pts[i].ts_ns) ?? fullT0);
      const xNext = i + 1 < pts.length ? xOfNs(parseNsBig(pts[i + 1].ts_ns) ?? fullT0) : x + 4;
      const bw = Math.max(4, xNext - x);
      ctx.fillStyle = "rgba(239, 68, 68, 0.16)";
      ctx.fillRect(x, padT, bw, priceH);
      drawHatchRect(ctx, x, padT, bw, priceH);
    }
  }

  // Quote mid curve broken across GAPs (never interpolate across non-1 health)
  ctx.strokeStyle = "#14b8a6";
  ctx.lineWidth = 1.8;
  let penDown = false;
  ctx.beginPath();
  for (const p of pts) {
    if (p.health !== 1) {
      penDown = false;
      continue;
    }
    const x = xOfNs(parseNsBig(p.ts_ns) ?? fullT0);
    const y = yOf(p.close);
    if (!penDown) {
      ctx.moveTo(x, y);
      penDown = true;
    } else {
      ctx.lineTo(x, y);
    }
  }
  ctx.stroke();

  // Compare symbol: relative return index from common visible baseline (broken across gaps!)
  if (opts.compareData && opts.compareData.points.length > 1) {
    const cPts = (cutoffBig !== null
      ? opts.compareData.points.filter((p) => (parseNsBig(p.ts_ns) ?? 0n) <= cutoffBig)
      : opts.compareData.points
    );
    const baseMain = pts.find((p) => p.health === 1)?.close ?? 0;
    const baseCmp = cPts.find((p) => p.health === 1)?.close ?? 0;
    if (baseMain > 0 && baseCmp > 0) {
      const rets = cPts.filter((c) => c.health === 1).map((c) => (c.close / baseCmp - 1) * 100);
      const minRet = Math.min(...rets, -0.05);
      const maxRet = Math.max(...rets, 0.05);
      ctx.strokeStyle = "#f0b90b";
      ctx.lineWidth = 1.3;
      let cDown = false;
      ctx.beginPath();
      for (const c of cPts) {
        if (c.health !== 1) {
          cDown = false;
          continue;
        }
        const ret = (c.close / baseCmp - 1) * 100;
        const x = xOfNs(parseNsBig(c.ts_ns) ?? fullT0);
        const y = padT + (1 - (ret - minRet) / Math.max(1e-6, maxRet - minRet)) * priceH;
        if (!cDown) {
          ctx.moveTo(x, y);
          cDown = true;
        } else {
          ctx.lineTo(x, y);
        }
      }
      ctx.stroke();
      ctx.fillStyle = "#f0b90b";
      ctx.fillText(
        `对比 ${opts.compareData.symbol} 相对收益（仅供参考，不代表领先滞后）`,
        cssW - padR - 330,
        padT + 14,
      );
      ctx.fillText(`${maxRet >= 0 ? "+" : ""}${maxRet.toFixed(2)}%`, cssW - padR + 4, padT + 10);
      ctx.fillText(`${minRet >= 0 ? "+" : ""}${minRet.toFixed(2)}%`, cssW - padR + 4, padT + priceH);
    }
  }

  // Quality strip (color + hatch + Chinese labels)
  for (let i = 0; i < pts.length; i++) {
    const x = xOfNs(parseNsBig(pts[i].ts_ns) ?? fullT0);
    const xNext = i + 1 < pts.length ? xOfNs(parseNsBig(pts[i + 1].ts_ns) ?? fullT0) : x + 4;
    const w = Math.max(3, xNext - x);
    ctx.fillStyle = pts[i].health === 1 ? "#22c55e" : "#ef4444";
    ctx.fillRect(x, qualY, w, 9);
    if (pts[i].health !== 1) drawHatchRect(ctx, x, qualY, w, 9);
  }
  ctx.fillStyle = "#94a3b8";
  ctx.fillText("数据质量", 8, qualY + 9);

  // True UTC/Local time axis labels
  for (let t = 0; t <= 4; t++) {
    const ns = fullT0 + BigInt(Math.floor((spanNs * t) / 4));
    const x = padL + (plotW * t) / 4;
    ctx.fillText(formatNsShortTime(ns.toString(), opts.timezone), Math.max(padL, x - 26), qualY + 26);
  }

  if (qd.gap_segments.length > 0) {
    ctx.fillStyle = "#fca5a5";
    ctx.fillText(`检测到 ${qd.gap_segments.length} 处数据缺口（缺口处曲线断开，禁止插值）`, padL, qualY + 41);
  } else {
    ctx.fillStyle = "#86efac";
    ctx.fillText("连续健康窗口（无缺口）", padL, qualY + 41);
  }

  // Playback cursor line T
  if (cutoffBig !== null && cutoffBig >= fullT0 && cutoffBig <= fullT1) {
    const cx = xOfNs(cutoffBig);
    ctx.strokeStyle = "#38bdf8";
    ctx.lineWidth = 1.6;
    ctx.beginPath();
    ctx.moveTo(cx, padT);
    ctx.lineTo(cx, qualY + 9);
    ctx.stroke();
    ctx.fillStyle = "#38bdf8";
    ctx.fillText("回放游标 T", Math.min(cx + 4, cssW - 110), padT + 14);
  }

  // Hover crosshair (ONLY reflects visible prefix <= T!)
  if (opts.hoverXRatio !== null && opts.hoverXRatio >= 0 && opts.hoverXRatio <= 1) {
    const targetNs = fullT0 + BigInt(Math.floor(opts.hoverXRatio * spanNs));
    let nearest = pts[0];
    let bestDist = Infinity;
    for (const p of pts) {
      const pNs = parseNsBig(p.ts_ns) ?? fullT0;
      const dist = Math.abs(Number(pNs - targetNs));
      if (dist < bestDist) {
        bestDist = dist;
        nearest = p;
      }
    }
    const hx = xOfNs(parseNsBig(nearest.ts_ns) ?? fullT0);
    const hy = yOf(nearest.close);
    ctx.strokeStyle = "rgba(240, 185, 11, 0.75)";
    ctx.setLineDash([4, 3]);
    ctx.beginPath();
    ctx.moveTo(hx, padT);
    ctx.lineTo(hx, qualY + 9);
    ctx.stroke();
    ctx.setLineDash([]);

    const boxX = Math.min(hx + 8, cssW - 320);
    ctx.fillStyle = "#0f172a";
    ctx.strokeStyle = "#f0b90b";
    ctx.fillRect(boxX, padT + 4, 312, 66);
    ctx.strokeRect(boxX, padT + 4, 312, 66);
    ctx.fillStyle = "#f8fafc";
    ctx.fillText(`${formatNsTimestamp(nearest.ts_ns, opts.timezone)}`, boxX + 8, padT + 19);
    ctx.fillText(
      `中价=${nearest.close.toFixed(2)} 买一=${nearest.bid.toFixed(2)} 卖一=${nearest.ask.toFixed(2)}`,
      boxX + 8,
      padT + 35,
    );
    ctx.fillText(
      `状态=${nearest.health === 1 ? "连续正常" : "数据缺口"} 样本=${nearest.sample_count} 来源=${nearest.source}`,
      boxX + 8,
      padT + 51,
    );
    ctx.fillStyle = "#f0b90b";
    ctx.beginPath();
    ctx.arc(hx, hy, 4, 0, Math.PI * 2);
    ctx.fill();
  }
}
