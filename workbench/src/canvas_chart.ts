import type { ChartWindowResponse, ClockMode, TimezoneMode } from "./types";
import { formatNsTimestamp } from "./types";

export interface CanvasRenderOptions {
  data: ChartWindowResponse;
  clockMode: ClockMode;
  timezone: TimezoneMode;
  hoverIndex: number | null;
  compareData?: ChartWindowResponse | null;
}

export function renderReplayCanvas(canvas: HTMLCanvasElement, opts: CanvasRenderOptions): void {
  const ctx = canvas.getContext("2d");
  if (!ctx) return;

  const dpr = window.devicePixelRatio || 1;
  const cssW = canvas.clientWidth || 960;
  const cssH = canvas.clientHeight || 330;
  if (canvas.width !== Math.floor(cssW * dpr) || canvas.height !== Math.floor(cssH * dpr)) {
    canvas.width = Math.floor(cssW * dpr);
    canvas.height = Math.floor(cssH * dpr);
  }
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

  ctx.fillStyle = "#080c12";
  ctx.fillRect(0, 0, cssW, cssH);

  const pts = opts.data.points;
  if (!pts.length) {
    ctx.fillStyle = "#94a3b8";
    ctx.font = "13px monospace";
    ctx.fillText("No tick / bar data indexed for this window. Click 'Rebuild Index' or run MCP query.", 24, cssH / 2);
    return;
  }

  const padL = 68;
  const padR = 16;
  const padT = 30;
  const padB = 42;
  const plotW = Math.max(40, cssW - padL - padR);
  const priceH = Math.max(80, cssH - padT - padB - 40);
  const qualY = padT + priceH + 10;

  let minP = Infinity;
  let maxP = -Infinity;
  for (const p of pts) {
    if (p.health === 1) {
      if (p.low < minP) minP = p.low;
      if (p.high > maxP) maxP = p.high;
    }
  }
  if (!Number.isFinite(minP) || !Number.isFinite(maxP) || maxP <= minP) {
    minP = 94900;
    maxP = 95100;
  }
  const margin = (maxP - minP) * 0.08 || 1;
  minP -= margin;
  maxP += margin;

  const xOf = (idx: number) => padL + (idx / Math.max(1, pts.length - 1)) * plotW;
  const yOf = (px: number) => padT + ((maxP - px) / (maxP - minP)) * priceH;

  // Header legend inside plot reflecting active clock & source
  ctx.fillStyle = "#cbd5e1";
  ctx.font = "11px monospace";
  const clockLabel = opts.clockMode === "strategy_visible" ? "Strategy Visible Clock (Proxy where noted)" : "Exchange Event Clock (Diagnostic)";
  ctx.fillText(`${opts.data.market}:${opts.data.symbol} | ${clockLabel} | Rows=${opts.data.total_rows_in_window} | Query=${opts.data.query_ms.toFixed(1)}ms`, padL, 18);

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

  // Highlight GAP intervals distinctly AND break curve lines across non-1 health!
  for (let i = 0; i < pts.length; i++) {
    const x = xOf(i);
    if (pts[i].health !== 1) {
      ctx.fillStyle = "rgba(239, 68, 68, 0.18)";
      const bw = Math.max(3, plotW / pts.length);
      ctx.fillRect(x - bw / 2, padT, bw, priceH);
    }
  }

  // Bid/Ask envelope & Mid curve broken across GAPs (never interpolate over discontinuous segments)
  ctx.strokeStyle = "#14b8a6";
  ctx.lineWidth = 1.8;
  let penDown = false;
  ctx.beginPath();
  for (let i = 0; i < pts.length; i++) {
    const p = pts[i];
    if (p.health !== 1) {
      penDown = false;
      continue;
    }
    const x = xOf(i);
    const y = yOf(p.close);
    if (!penDown) {
      ctx.moveTo(x, y);
      penDown = true;
    } else {
      ctx.lineTo(x, y);
    }
  }
  ctx.stroke();

  // Compare symbol normalized curve overlay when selected
  if (opts.compareData && opts.compareData.points.length > 1) {
    const cPts = opts.compareData.points;
    let cMin = Infinity;
    let cMax = -Infinity;
    for (const c of cPts) {
      if (c.health === 1) {
        if (c.close < cMin) cMin = c.close;
        if (c.close > cMax) cMax = c.close;
      }
    }
    if (cMax > cMin) {
      ctx.strokeStyle = "#f0b90b";
      ctx.lineWidth = 1.2;
      let cDown = false;
      ctx.beginPath();
      for (let i = 0; i < cPts.length; i++) {
        if (cPts[i].health !== 1) {
          cDown = false;
          continue;
        }
        const normY = padT + (1 - (cPts[i].close - cMin) / (cMax - cMin)) * priceH;
        const x = padL + (i / Math.max(1, cPts.length - 1)) * plotW;
        if (!cDown) {
          ctx.moveTo(x, normY);
          cDown = true;
        } else {
          ctx.lineTo(x, normY);
        }
      }
      ctx.stroke();
    }
  }

  // Quality strip (LIVE = green, GAP/STALE = red, plus text labels)
  for (let i = 0; i < pts.length; i++) {
    const x = xOf(i);
    const w = Math.max(2, plotW / pts.length);
    ctx.fillStyle = pts[i].health === 1 ? "#22c55e" : "#ef4444";
    ctx.fillRect(x - w / 2, qualY, w, 8);
  }
  ctx.fillStyle = "#94a3b8";
  ctx.fillText("QUALITY", 8, qualY + 8);
  if (opts.data.gap_segments.length > 0) {
    ctx.fillStyle = "#fca5a5";
    ctx.fillText(`GAP segments: ${opts.data.gap_segments.length} (curve broken across gaps)`, padL, qualY + 22);
  } else {
    ctx.fillStyle = "#86efac";
    ctx.fillText("LIVE / Continuous healthy window", padL, qualY + 22);
  }

  // Hover crosshair + BigInt string timestamp tooltip
  if (opts.hoverIndex !== null && pts[opts.hoverIndex]) {
    const idx = opts.hoverIndex;
    const hp = pts[idx];
    const hx = xOf(idx);
    const hy = yOf(hp.close);
    ctx.strokeStyle = "rgba(240, 185, 11, 0.7)";
    ctx.setLineDash([4, 3]);
    ctx.beginPath();
    ctx.moveTo(hx, padT);
    ctx.lineTo(hx, qualY + 8);
    ctx.stroke();
    ctx.setLineDash([]);

    ctx.fillStyle = "#0f172a";
    ctx.strokeStyle = "#f0b90b";
    ctx.fillRect(Math.min(hx + 8, cssW - 310), padT + 4, 300, 56);
    ctx.strokeRect(Math.min(hx + 8, cssW - 310), padT + 4, 300, 56);
    ctx.fillStyle = "#f8fafc";
    const tx = Math.min(hx + 14, cssW - 304);
    ctx.fillText(`${formatNsTimestamp(hp.ts_ns, opts.timezone)}`, tx, padT + 20);
    ctx.fillText(`mid=${hp.close.toFixed(2)} bid=${hp.bid.toFixed(2)} ask=${hp.ask.toFixed(2)}`, tx, padT + 36);
    ctx.fillText(`health=${hp.health === 1 ? "LIVE" : "GAP (no interp)"} vol=${hp.volume.toFixed(3)}`, tx, padT + 50);
    ctx.fillStyle = "#f0b90b";
    ctx.beginPath();
    ctx.arc(hx, hy, 4, 0, Math.PI * 2);
    ctx.fill();
  }
}
