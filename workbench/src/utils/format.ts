/**
 * Tick/step-aware numeric formatters (M-WB2 2.8 / C15) and safe error sanitization (21-3).
 */
import type { SymbolSpecResponse, UiError } from "../types";

export function formatPriceBySpec(value: number | null | undefined, spec?: SymbolSpecResponse | null): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return "—";
  const precision = spec ? Math.max(0, Math.min(8, spec.price_precision)) : 2;
  return value.toLocaleString("en-US", {
    minimumFractionDigits: precision,
    maximumFractionDigits: precision,
  });
}

export function formatQtyBySpec(value: number | null | undefined, spec?: SymbolSpecResponse | null): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return "—";
  const precision = spec ? Math.max(0, Math.min(8, spec.qty_precision)) : 3;
  return value.toFixed(precision);
}

export function formatNotional(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return "—";
  const abs = Math.abs(value);
  if (abs >= 1e9) return `${(value / 1e9).toFixed(2)}B`;
  if (abs >= 1e6) return `${(value / 1e6).toFixed(2)}M`;
  if (abs >= 1e4) return `${(value / 1e4).toFixed(2)}万`;
  return value.toFixed(2);
}

/**
 * Strips HTML bodies, Authorization headers, and query strings from raw error strings
 * per Doc 21 §3 / Doc 23 3.6 so users see a concise Chinese summary + expandable technical detail.
 */
export function sanitizeError(raw: unknown, code = "OPERATION_ERROR"): UiError {
  const txt = String(raw ?? "未知错误");
  const stripped = txt
    .replace(/<!doctype[\s\S]*$/i, "")
    .replace(/<html[\s\S]*$/i, "")
    .replace(/<[^>]+>/g, " ")
    .replace(/authorization\s*[:=]\s*[^\s,;]+/gi, "authorization=[REDACTED]")
    .replace(/(https?:\/\/[^\s?]+)\?[^\s"']+/gi, "$1?[REDACTED]")
    .replace(/\s+/g, " ")
    .trim();

  let summary = "操作未完成，请展开技术详情查看原因。";
  if (/403|forbidden/i.test(stripped)) {
    summary = "远端数据源拒绝访问 (HTTP 403)，请检查发布权限或网络通道。";
  } else if (/offline|离线/i.test(stripped)) {
    summary = "当前处于离线模式，未发起任何网络请求。";
  } else if (/revision_not_found/i.test(stripped)) {
    summary = "指定的历史修订不存在，请重新选择有效修订。";
  } else if (/insufficient_coverage|partial/i.test(stripped)) {
    summary = "目标窗口数据覆盖不完整，已拦截严格操作。";
  } else if (/clock_policy_incompatible/i.test(stripped)) {
    summary = "诊断时钟冻结的数据集不可用于严格特征或回测，请按接收时钟重新冻结。";
  } else if (/canceled|cancelled|已取消/i.test(stripped)) {
    summary = "任务已安全取消，原有数据与索引已保留。";
  } else if (/os error 32|正在使用此文件/i.test(stripped)) {
    summary = "索引文件正被读取占用，已安全中止替换并保留原索引。";
  } else if (/安全保护|05 第 6 条/i.test(stripped)) {
    summary = stripped;
  } else if (stripped.length > 0 && stripped.length <= 90) {
    summary = stripped;
  }

  return {
    code,
    summary,
    detail: stripped || "无更多错误详情",
  };
}

export function isoToUtcNs(iso: string): string | null {
  const t = Date.parse(iso.endsWith("Z") ? iso : `${iso}Z`);
  if (!Number.isFinite(t)) return null;
  return (BigInt(Math.trunc(t)) * 1_000_000n).toString();
}

export function utcNsToIsoInput(nsStr: string | null | undefined): string {
  if (!nsStr || nsStr === "0") return "";
  try {
    const ms = Number(BigInt(nsStr) / 1_000_000n);
    const d = new Date(ms);
    if (Number.isNaN(d.getTime())) return "";
    return d.toISOString().slice(0, 19);
  } catch {
    return "";
  }
}
