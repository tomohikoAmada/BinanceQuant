/**
 * 3-Step Download & Smart-Catchup Wizard (M-WB3 3.2 / 3.3 / WD6 / Memo #6):
 * - Step 1: Scope (symbol autocomplete, friendly stream names + dependency hints, "Use Current Chart Window", defaults from WorkbenchContext — never hardcoded 2026-11-15!)
 * - Step 2: Preview (`manage_local_cache(action="estimate")` with monotonic `previewRequestSeq` stale-response drop, nested `estimate.revision_id` lock, `estimated_manifest_bytes` & unknown-size display)
 * - Step 3: Confirm (WD6 One-Shot Online Authorization when offline: shows target source & estimated bytes, submits locked plan, auto-restores offline! Safe manual/confirmed indexing per 2026-12-07 Memo #6!)
 */
import React, { useEffect, useMemo, useRef, useState } from "react";
import * as Dialog from "@radix-ui/react-dialog";
import { useWorkbenchStore } from "../../stores/workbenchStore";
import { useToastStore } from "../../stores/toastStore";
import { useTaskStore } from "../../stores/taskStore";
import { mcpCallTool, startDownloadPipeline } from "../../tauri/commands";
import { formatBytes, toRecorderMarket } from "../../types";
import { isoToUtcNs, sanitizeError, utcNsToIsoInput } from "../../utils/format";

const STREAM_OPTIONS = [
  { id: "agg_trade", label: "聚合成交", hint: "逐笔成交与 K 线来源" },
  { id: "book_ticker", label: "买一卖一报价 (BBO)", hint: "高频最优报价" },
  { id: "diff_depth", label: "十档深度（自动附带快照基线）", hint: "L2 深度增量；含大量数据，下载后建议按目标子窗手动建索引" },
  { id: "liquidation", label: "已观测强平", hint: "forceOrder 推送快照" },
];

const KNOWN_SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT"];

export interface DownloadPreviewPlan {
  revision_id: string;
  manifest_sha256: string;
  ready_chunks_matched: number;
  already_cached_chunks: number;
  download_chunks: number;
  estimated_raw_bytes: number;
  estimated_manifest_bytes: number;
  estimated_catalog_bytes: number;
  estimated_download_bytes: number;
  unknown_size_manifest_count: number;
  partial_coverage: boolean;
  gap_count: number;
  pending_omitted_count: number;
  total_job_items: number;
  locked_arguments: Record<string, unknown>;
}

export const DownloadWizard: React.FC = () => {
  const {
    cfg,
    dataRoot,
    workspaceRoot,
    market,
    symbol,
    windowStartNs,
    windowEndNs,
    online,
    downloadWizardOpen,
    downloadPrefill,
    closeDownloadWizard,
    setOnline,
    setTaskDrawerOpen,
    trackedResearchJobIds,
  } = useWorkbenchStore();
  const { pushSuccess, pushError } = useToastStore();
  const refreshExternal = useTaskStore((s) => s.refreshExternal);

  const [step, setStep] = useState<1 | 2 | 3>(1);
  const [dlMarket, setDlMarket] = useState<"usdm" | "spot">("usdm");
  const [dlSymbol, setDlSymbol] = useState<string>("BTCUSDT");
  const [streams, setStreams] = useState<string[]>(["agg_trade", "book_ticker"]);
  const [startIso, setStartIso] = useState<string>("");
  const [endIso, setEndIso] = useState<string>("");
  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewPlan, setPreviewPlan] = useState<DownloadPreviewPlan | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const [oneShotConfirmOpen, setOneShotConfirmOpen] = useState(false);
  const [autoIndexChecked, setAutoIndexChecked] = useState(false);

  const previewSeqRef = useRef(0);

  // Sync defaults from current WorkbenchContext / prefill every time dialog opens
  useEffect(() => {
    if (!downloadWizardOpen) return;
    setStep(1);
    setPreviewPlan(null);
    setOneShotConfirmOpen(false);
    setAutoIndexChecked(false);
    const mkt = toRecorderMarket(downloadPrefill?.market ?? market) ?? "usdm";
    setDlMarket(mkt);
    setDlSymbol((downloadPrefill?.symbol ?? symbol).toUpperCase());
    setStreams(downloadPrefill?.streams?.length ? downloadPrefill.streams : ["agg_trade", "book_ticker"]);
    const sNs = downloadPrefill?.startNs ?? windowStartNs;
    const eNs = downloadPrefill?.endNs ?? windowEndNs;
    if (sNs && eNs) {
      setStartIso(utcNsToIsoInput(sNs));
      setEndIso(utcNsToIsoInput(eNs));
    } else {
      const now = new Date();
      const oneHourAgo = new Date(now.getTime() - 3600_000);
      setStartIso(oneHourAgo.toISOString().slice(0, 19));
      setEndIso(now.toISOString().slice(0, 19));
    }
  }, [downloadWizardOpen, downloadPrefill, market, symbol, windowStartNs, windowEndNs]);

  const memo6AutoIndexBlockedReason = useMemo(() => {
    if (streams.includes("diff_depth")) {
      return "包含十档深度流（diff_depth），为避免大事务 WAL 膨胀，下载后请按需分窗手动确认建索引。";
    }
    if (previewPlan && previewPlan.estimated_download_bytes > 524_288_000) {
      return "预计下载超过 500 MiB，下载后请手动确认建索引。";
    }
    const sNs = isoToUtcNs(startIso);
    const eNs = isoToUtcNs(endIso);
    if (sNs && eNs && BigInt(eNs) - BigInt(sNs) > 6n * 3600n * 1_000_000_000n) {
      return "时间窗超过 6 小时，下载后请按需手动确认建索引。";
    }
    return null;
  }, [streams, previewPlan, startIso, endIso]);

  const handleUseCurrentWindow = () => {
    if (windowStartNs && windowEndNs) {
      setStartIso(utcNsToIsoInput(windowStartNs));
      setEndIso(utcNsToIsoInput(windowEndNs));
      setPreviewPlan(null);
    } else {
      pushError({
        code: "NO_CUSTOM_WINDOW",
        summary: "当前图表未选定自定义起止窗，已保留当前时间设置。",
        detail: "可在行情页拖动覆盖条或选择自定义窗口后再点击此按钮。",
      });
    }
  };

  const handlePreview = async (forceOnline = false) => {
    if (!cfg) return;
    const startUtcNs = isoToUtcNs(startIso);
    const endUtcNs = isoToUtcNs(endIso);
    if (!startUtcNs || !endUtcNs || BigInt(endUtcNs) <= BigInt(startUtcNs)) {
      pushError({ code: "INVALID_WINDOW", summary: "终点时间必须晚于起点时间。", detail: `${startIso} .. ${endIso}` });
      return;
    }
    if (streams.length === 0) {
      pushError({ code: "NO_STREAMS", summary: "请至少选择一种数据流。", detail: "streams=[]" });
      return;
    }

    const reqSeq = ++previewSeqRef.current;
    setPreviewLoading(true);
    setPreviewPlan(null);
    const baseArgs: Record<string, unknown> = {
      action: "estimate",
      market: dlMarket,
      symbols: [dlSymbol.trim().toUpperCase()],
      streams,
      start_utc_ns: startUtcNs,
      end_utc_ns: endUtcNs,
      include_baseline: streams.includes("diff_depth"),
      offline: !(online || forceOnline),
    };

    try {
      const resp = await mcpCallTool({
        server: "recorder",
        cfg,
        dataRoot,
        workspaceRoot,
        toolName: "manage_local_cache",
        arguments: baseArgs,
      });
      // Stale response guard (Doc 21 / Invariant #2)
      if (reqSeq !== previewSeqRef.current) return;

      const nestedEst =
        resp.estimate && typeof resp.estimate === "object"
          ? (resp.estimate as Record<string, unknown>)
          : resp;
      const resolvedRevisionId = String(nestedEst.revision_id ?? resp.revision_id ?? "");
      const lockedArgs: Record<string, unknown> = {
        ...baseArgs,
        action: "prefetch",
        offline: false,
      };
      if (resolvedRevisionId) {
        lockedArgs.revision_id = resolvedRevisionId;
      }

      setPreviewPlan({
        revision_id: resolvedRevisionId,
        manifest_sha256: String(nestedEst.manifest_sha256 ?? ""),
        ready_chunks_matched: Number(nestedEst.ready_chunks_matched ?? 0),
        already_cached_chunks: Number(nestedEst.already_cached_chunks ?? 0),
        download_chunks: Number(nestedEst.download_chunks ?? 0),
        estimated_raw_bytes: Number(nestedEst.estimated_raw_bytes ?? 0),
        estimated_manifest_bytes: Number(nestedEst.estimated_manifest_bytes ?? 0),
        estimated_catalog_bytes: Number(nestedEst.estimated_catalog_bytes ?? 0),
        estimated_download_bytes: Number(nestedEst.estimated_download_bytes ?? 0),
        unknown_size_manifest_count: Number(nestedEst.unknown_size_manifest_count ?? 0),
        partial_coverage: Boolean(nestedEst.partial_coverage),
        gap_count: Number(nestedEst.gap_count ?? 0),
        pending_omitted_count: Number(nestedEst.pending_omitted_count ?? 0),
        total_job_items: Number(nestedEst.total_job_items ?? 0),
        locked_arguments: lockedArgs,
      });
      setStep(2);
    } catch (e) {
      if (reqSeq !== previewSeqRef.current) return;
      pushError(sanitizeError(e, "ESTIMATE_ERROR"));
    } finally {
      if (reqSeq === previewSeqRef.current) setPreviewLoading(false);
    }
  };

  const executeLockedPrefetch = async (restoreOfflineAfter: boolean) => {
    if (!cfg || !previewPlan) return;
    setSubmitting(true);
    const prevOnline = online;
    try {
      if (restoreOfflineAfter) setOnline(true);
      await startDownloadPipeline({
        recorderBin: cfg.default_recorder_bin,
        dataRoot,
        prefetchArguments: previewPlan.locked_arguments,
        streams,
        estimatedDownloadBytes: previewPlan.estimated_download_bytes,
        startUtcNs: String(previewPlan.locked_arguments.start_utc_ns ?? ""),
        endUtcNs: String(previewPlan.locked_arguments.end_utc_ns ?? ""),
        autoIndex: autoIndexChecked && !memo6AutoIndexBlockedReason,
      });
      pushSuccess(
        restoreOfflineAfter
          ? "已完成单次联网授权并提交下载任务，已自动恢复离线模式。"
          : "已按锁定修订提交下载任务，可在任务抽屉跟踪进度。",
      );
      closeDownloadWizard();
      setTaskDrawerOpen(true);
      void refreshExternal({
        cfg,
        dataRoot,
        workspaceRoot,
        offline: restoreOfflineAfter ? true : !online,
        researchJobIds: trackedResearchJobIds,
      });
    } catch (e) {
      pushError(sanitizeError(e, "PREFETCH_SUBMIT_ERROR"));
    } finally {
      if (restoreOfflineAfter && !prevOnline) {
        setOnline(false);
      }
      setSubmitting(false);
      setOneShotConfirmOpen(false);
    }
  };

  const toggleStream = (id: string) => {
    setPreviewPlan(null);
    setStreams((prev) => (prev.includes(id) ? prev.filter((x) => x !== id) : [...prev, id]));
  };

  return (
    <Dialog.Root open={downloadWizardOpen} onOpenChange={(v) => { if (!v) closeDownloadWizard(); }}>
      <Dialog.Portal>
        <Dialog.Overlay className="dialog-overlay">
          <Dialog.Content className="dialog-content" data-testid="download-wizard">
            <div className="row" style={{ justifyContent: "space-between" }}>
              <Dialog.Title style={{ margin: 0, fontSize: 16 }}>下载数据与智能补齐</Dialog.Title>
              <span className={`tag ${online ? "ok" : "neutral"}`}>{online ? "在线模式" : "离线模式（零网络请求）"}</span>
            </div>

            {/* Step Indicator */}
            <div className="row">
              <span className={`tag ${step === 1 ? "info" : "ok"}`}>1. 选择范围</span>
              <span className={`tag ${step === 2 ? "info" : step > 2 ? "ok" : "neutral"}`}>2. 预览锁定计划</span>
              <span className={`tag ${step === 3 ? "info" : "neutral"}`}>3. 确认提交</span>
            </div>

            {step === 1 && (
              <div className="col">
                <div className="row">
                  <label style={{ flex: 1 }}>
                    市场：
                    <select
                      data-testid="dl-market"
                      style={{ width: "100%" }}
                      value={dlMarket}
                      onChange={(e) => { setDlMarket(e.target.value as "usdm" | "spot"); setPreviewPlan(null); }}
                    >
                      <option value="usdm">USD-M 永续 (usdm)</option>
                      <option value="spot">现货 (spot)</option>
                    </select>
                  </label>
                  <label style={{ flex: 1 }}>
                    交易对：
                    <input
                      data-testid="dl-symbol"
                      list="dl-known-symbols"
                      style={{ width: "100%" }}
                      value={dlSymbol}
                      onChange={(e) => { setDlSymbol(e.target.value.toUpperCase()); setPreviewPlan(null); }}
                    />
                    <datalist id="dl-known-symbols">
                      {KNOWN_SYMBOLS.map((s) => <option key={s} value={s} />)}
                    </datalist>
                  </label>
                </div>

                <div className="col">
                  <div className="sub">数据流选择</div>
                  {STREAM_OPTIONS.map((opt) => (
                    <label key={opt.id} className="row" style={{ gap: 6 }}>
                      <input type="checkbox" checked={streams.includes(opt.id)} onChange={() => toggleStream(opt.id)} />
                      <span><strong>{opt.label}</strong> <span className="sub">— {opt.hint}</span></span>
                    </label>
                  ))}
                </div>

                <div className="row">
                  <label style={{ flex: 1 }}>
                    起点 UTC：
                    <input
                      type="datetime-local"
                      step={1}
                      style={{ width: "100%" }}
                      value={startIso}
                      onChange={(e) => { setStartIso(e.target.value); setPreviewPlan(null); }}
                    />
                  </label>
                  <label style={{ flex: 1 }}>
                    终点 UTC：
                    <input
                      type="datetime-local"
                      step={1}
                      style={{ width: "100%" }}
                      value={endIso}
                      onChange={(e) => { setEndIso(e.target.value); setPreviewPlan(null); }}
                    />
                  </label>
                  <button type="button" className="sm" onClick={handleUseCurrentWindow} style={{ alignSelf: "flex-end" }}>
                    使用当前图表窗口
                  </button>
                </div>

                <div className="sub mono">目标目录：{dataRoot}</div>

                <div className="row" style={{ justifyContent: "flex-end" }}>
                  <button type="button" onClick={closeDownloadWizard}>取消</button>
                  <button
                    type="button"
                    className="primary"
                    disabled={previewLoading}
                    data-testid="btn-dl-preview"
                    onClick={() => void handlePreview(false)}
                  >
                    {previewLoading ? "正在估算…" : "下一步：预览下载计划"}
                  </button>
                </div>
              </div>
            )}

            {step >= 2 && previewPlan && (
              <div className="col" data-testid="dl-preview-summary">
                <div className="card col" style={{ background: "var(--surface-2)" }}>
                  <div className="row" style={{ justifyContent: "space-between" }}>
                    <strong>锁定修订：<span className="mono">{previewPlan.revision_id || "（未返回）"}</span></strong>
                    <span className={`tag ${previewPlan.partial_coverage ? "warn" : "ok"}`}>
                      {previewPlan.partial_coverage ? "部分覆盖" : "窗口完整"}
                    </span>
                  </div>
                  <div className="row">
                    <div>需下载块：<strong>{previewPlan.download_chunks}</strong> / 命中 {previewPlan.ready_chunks_matched}</div>
                    <div>已缓存可复用：<strong>{previewPlan.already_cached_chunks}</strong></div>
                    <div>预计净下载：<strong>{formatBytes(previewPlan.estimated_download_bytes)}</strong></div>
                  </div>
                  <div className="sub mono">
                    原始块 {formatBytes(previewPlan.estimated_raw_bytes)} · 清单 {formatBytes(previewPlan.estimated_manifest_bytes)} · 目录 {formatBytes(previewPlan.estimated_catalog_bytes)} · 大小未知清单 {previewPlan.unknown_size_manifest_count} · 缺口 {previewPlan.gap_count} · 待封存 {previewPlan.pending_omitted_count}
                  </div>
                </div>

                {/* Safe Indexing Checkbox (2026-12-07 Memo #6 Guardrail) */}
                <div className="card" style={{ padding: 10 }}>
                  <label className="row">
                    <input
                      type="checkbox"
                      disabled={Boolean(memo6AutoIndexBlockedReason)}
                      checked={autoIndexChecked && !memo6AutoIndexBlockedReason}
                      onChange={(e) => setAutoIndexChecked(e.target.checked)}
                    />
                    <span>下载完成后自动建索引（默认关闭，仅小窗口非深度流可用）</span>
                  </label>
                  {memo6AutoIndexBlockedReason && (
                    <div className="sub" style={{ color: "var(--warn)", marginTop: 4 }}>
                      ⚠ {memo6AutoIndexBlockedReason}
                    </div>
                  )}
                </div>

                {/* WD6 Single-Shot Online Authorization Confirmation */}
                {oneShotConfirmOpen && (
                  <div className="card col" style={{ borderColor: "var(--warn)", background: "var(--warn-bg)" }} data-testid="wd6-oneshot-confirm">
                    <strong>单次联网授权确认</strong>
                    <div className="sub">
                      本次提交将临时允许访问已配置的 Recorder 远端数据源，拉取锁定修订 <span className="mono">{previewPlan.revision_id}</span> 的 {previewPlan.download_chunks} 个数据块（预计 {formatBytes(previewPlan.estimated_download_bytes)}）。提交完成后将自动恢复离线模式。
                    </div>
                    <div className="row" style={{ justifyContent: "flex-end" }}>
                      <button type="button" onClick={() => setOneShotConfirmOpen(false)}>返回</button>
                      <button
                        type="button"
                        className="primary"
                        disabled={submitting}
                        data-testid="btn-wd6-confirm-submit"
                        onClick={() => void executeLockedPrefetch(true)}
                      >
                        {submitting ? "提交中…" : "确认本次联网并提交"}
                      </button>
                    </div>
                  </div>
                )}

                <div className="row" style={{ justifyContent: "space-between" }}>
                  <button type="button" onClick={() => setStep(1)}>上一步</button>
                  <div className="row">
                    {!online ? (
                      <button
                        type="button"
                        className="primary"
                        disabled={submitting}
                        data-testid="btn-wd6-oneshot"
                        onClick={() => { setStep(3); setOneShotConfirmOpen(true); }}
                      >
                        本次允许联网并提交
                      </button>
                    ) : (
                      <button
                        type="button"
                        className="primary"
                        disabled={submitting}
                        data-testid="btn-dl-submit-online"
                        onClick={() => void executeLockedPrefetch(false)}
                      >
                        {submitting ? "提交中…" : "确认并开始下载"}
                      </button>
                    )}
                  </div>
                </div>
              </div>
            )}
          </Dialog.Content>
        </Dialog.Overlay>
      </Dialog.Portal>
    </Dialog.Root>
  );
};
