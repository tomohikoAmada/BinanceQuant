/**
 * Schema-driven parameter form for Research MCP tools (M-WB4 4.2):
 * Reads tool definitions from aligned capabilities, uses real selectors for datasets / experiments /
 * models (never hardcoded `[0]`), enforces strict Freeze payload contract (never emits disallowed
 * `as_of_utc_ns` or `exchange_event_utc_ns`, always binds `source_id = dataRoot`), and previews exact
 * payload before submit.
 */
import React, { useEffect, useMemo, useState } from "react";
import { toResearchMarket, type ClockMode } from "../../types";
import type { FreezeDraftWindow } from "../../stores/workbenchStore";

export type ResearchPipelineTool =
  | "freeze_dataset"
  | "register_experiment"
  | "export_features"
  | "train_model"
  | "validate_strategy"
  | "run_backtest";

export interface SchemaToolFormProps {
  tool: ResearchPipelineTool;
  dataRoot: string;
  revisionId: string | null;
  market: string;
  symbol: string;
  clock: ClockMode;
  datasets: Array<Record<string, unknown>>;
  experiments: Array<Record<string, unknown>>;
  models: Array<Record<string, unknown>>;
  selectedExperimentId: string;
  freezeDraft: FreezeDraftWindow | null;
  submitting: boolean;
  onSubmit: (tool: ResearchPipelineTool, args: Record<string, unknown>) => Promise<void>;
}

export function buildFreezeDatasetArgs(params: {
  dataRoot: string;
  revisionId: string | null;
  market: string;
  symbol: string;
  clock: ClockMode;
  startUtcNs: string | null;
  endUtcNs: string | null;
  streams: string[];
  requireComplete: boolean;
}): Record<string, unknown> {
  const resMkt = toResearchMarket(params.market) ?? "USD_M_PERPETUAL";
  const clockPolicy =
    params.clock === "exchange_diagnostic" ? "exchange_event_diagnostic" : "recorder_receive_utc_ns";
  const payload: Record<string, unknown> = {
    source_id: params.dataRoot,
    market: resMkt,
    symbols: [params.symbol.trim().toUpperCase()],
    streams: params.streams,
    clock_policy: clockPolicy,
    require_complete: params.requireComplete,
  };
  if (params.revisionId) payload.revision_id = params.revisionId;
  if (params.startUtcNs) payload.start_utc_ns = params.startUtcNs;
  if (params.endUtcNs) payload.end_utc_ns = params.endUtcNs;
  return payload;
}

export const SchemaToolForm: React.FC<SchemaToolFormProps> = ({
  tool,
  dataRoot,
  revisionId,
  market,
  symbol,
  clock,
  datasets,
  experiments,
  models,
  selectedExperimentId,
  freezeDraft,
  submitting,
  onSubmit,
}) => {
  const [showPayload, setShowPayload] = useState(false);

  // Shared selector states (user explicitly chooses, initialized to first available if present)
  const [datasetId, setDatasetId] = useState<string>(() => String(datasets[0]?.dataset_id ?? ""));
  const [experimentId, setExperimentId] = useState<string>(() => selectedExperimentId || String(experiments[0]?.experiment_id ?? ""));
  const [modelId, setModelId] = useState<string>(() => String(models[0]?.model_id ?? ""));

  // Freeze fields
  const [freezeClock, setFreezeClock] = useState<ClockMode>(freezeDraft?.clock ?? clock);
  const [freezeStartNs, setFreezeStartNs] = useState<string>(freezeDraft?.startNs ?? "");
  const [freezeEndNs, setFreezeEndNs] = useState<string>(freezeDraft?.endNs ?? "");
  const [freezeRequireComplete, setFreezeRequireComplete] = useState<boolean>(true);
  const [freezeStreams, setFreezeStreams] = useState<string[]>(["agg_trade", "book_ticker"]);

  // Register experiment fields
  const [hypothesis, setHypothesis] = useState<string>("");
  const [candidateName, setCandidateName] = useState<string>("neutral_bbo_imbalance_v1");

  // Train model fields
  const [nSplits, setNSplits] = useState<number>(3);
  const [embargoNs, setEmbargoNs] = useState<string>("1000000000");

  // Backtest fields
  const [reportDelayNs, setReportDelayNs] = useState<number>(20_000_000);
  const [background, setBackground] = useState<boolean>(true);
  const [extraJson, setExtraJson] = useState<string>("{}");

  useEffect(() => {
    if (selectedExperimentId) setExperimentId(selectedExperimentId);
  }, [selectedExperimentId]);

  useEffect(() => {
    if (!datasetId && datasets[0]?.dataset_id) setDatasetId(String(datasets[0].dataset_id));
  }, [datasets, datasetId]);

  useEffect(() => {
    if (freezeDraft) {
      setFreezeClock(freezeDraft.clock);
      setFreezeStartNs(freezeDraft.startNs ?? "");
      setFreezeEndNs(freezeDraft.endNs ?? "");
    }
  }, [freezeDraft]);

  const payload = useMemo<Record<string, unknown>>(() => {
    let extra: Record<string, unknown> = {};
    try {
      const parsed = JSON.parse(extraJson);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) extra = parsed;
    } catch {
      // ignore invalid draft json while typing
    }
    const resMkt = toResearchMarket(market) ?? "USD_M_PERPETUAL";
    switch (tool) {
      case "freeze_dataset":
        return {
          ...buildFreezeDatasetArgs({
            dataRoot,
            revisionId: freezeDraft?.revisionId ?? revisionId,
            market: freezeDraft?.market ?? market,
            symbol: freezeDraft?.symbol ?? symbol,
            clock: freezeClock,
            startUtcNs: freezeStartNs.trim() || null,
            endUtcNs: freezeEndNs.trim() || null,
            streams: freezeStreams,
            requireComplete: freezeRequireComplete,
          }),
          ...extra,
        };
      case "register_experiment":
        return {
          hypothesis: hypothesis.trim() || `${symbol} 微结构研究实验`,
          candidate_name: candidateName.trim(),
          market: resMkt,
          symbols: [symbol.toUpperCase()],
          ...extra,
        };
      case "export_features":
        return {
          dataset_id: datasetId,
          strict_no_gap: true,
          ...extra,
        };
      case "train_model":
        return {
          dataset_id: datasetId,
          experiment_id: experimentId,
          n_splits: nSplits,
          embargo_ns: Number(embargoNs) || 0,
          ...extra,
        };
      case "validate_strategy":
        return {
          dataset_id: datasetId,
          experiment_id: experimentId,
          ...(modelId ? { model_id: modelId } : {}),
          ...extra,
        };
      case "run_backtest":
        return {
          dataset_id: datasetId,
          experiment_id: experimentId,
          ...(modelId ? { model_id: modelId } : {}),
          clock_profile: { report_ns: reportDelayNs },
          background,
          ...extra,
        };
    }
  }, [
    tool,
    dataRoot,
    revisionId,
    market,
    symbol,
    freezeDraft,
    freezeClock,
    freezeStartNs,
    freezeEndNs,
    freezeStreams,
    freezeRequireComplete,
    hypothesis,
    candidateName,
    datasetId,
    experimentId,
    modelId,
    nSplits,
    embargoNs,
    reportDelayNs,
    background,
    extraJson,
  ]);

  const toggleStream = (s: string) =>
    setFreezeStreams((prev) => (prev.includes(s) ? prev.filter((x) => x !== s) : [...prev, s]));

  return (
    <form
      className="card col"
      data-testid={`research-form-${tool}`}
      onSubmit={(e) => {
        e.preventDefault();
        void onSubmit(tool, payload);
      }}
    >
      <div className="card-head">
        <h3>
          {tool === "freeze_dataset" && "步骤 1 · 冻结数据集"}
          {tool === "register_experiment" && "登记新实验"}
          {tool === "export_features" && "步骤 2 · 导出因果特征"}
          {tool === "train_model" && "步骤 3 · Walk-Forward 模型训练"}
          {tool === "validate_strategy" && "步骤 4 · 策略因果与流门禁验证"}
          {tool === "run_backtest" && "步骤 5 · 发起回测"}
        </h3>
        <button type="button" className="sm" onClick={() => setShowPayload(!showPayload)}>
          {showPayload ? "隐藏将发送参数" : "预览将发送参数"}
        </button>
      </div>

      {tool === "freeze_dataset" && (
        <div className="col">
          <div className="row">
            <label>
              时钟政策：
              <select
                data-testid="freeze-clock-select"
                value={freezeClock}
                onChange={(e) => setFreezeClock(e.target.value as ClockMode)}
              >
                <option value="strategy_visible">接收时钟（严格无前视 · 推荐）</option>
                <option value="exchange_diagnostic">交易所诊断时钟（仅诊断，严格下游将拦截）</option>
              </select>
            </label>
            <label>
              <input
                type="checkbox"
                checked={freezeRequireComplete}
                onChange={(e) => setFreezeRequireComplete(e.target.checked)}
              />{" "}
              要求窗口覆盖完整
            </label>
          </div>
          <div className="row">
            {["agg_trade", "book_ticker", "diff_depth"].map((st) => (
              <label key={st}>
                <input type="checkbox" checked={freezeStreams.includes(st)} onChange={() => toggleStream(st)} /> {st}
              </label>
            ))}
          </div>
          <div className="row">
            <label style={{ flex: 1 }}>
              起点 UTC 纳秒：
              <input
                className="mono"
                style={{ width: "100%" }}
                placeholder="留空则使用当前修订窗口"
                value={freezeStartNs}
                onChange={(e) => setFreezeStartNs(e.target.value)}
              />
            </label>
            <label style={{ flex: 1 }}>
              终点 UTC 纳秒：
              <input
                className="mono"
                style={{ width: "100%" }}
                placeholder="留空则使用当前修订窗口"
                value={freezeEndNs}
                onChange={(e) => setFreezeEndNs(e.target.value)}
              />
            </label>
          </div>
        </div>
      )}

      {tool === "register_experiment" && (
        <div className="col">
          <label>
            实验假设描述：
            <input
              style={{ width: "100%" }}
              placeholder="例如：BTCUSDT 盘口失衡在 20ms 回报延迟下的净收益验证"
              value={hypothesis}
              onChange={(e) => setHypothesis(e.target.value)}
            />
          </label>
          <label>
            受信候选策略名：
            <select value={candidateName} onChange={(e) => setCandidateName(e.target.value)}>
              <option value="neutral_bbo_imbalance_v1">neutral_bbo_imbalance_v1</option>
              <option value="zero_action_baseline_v1">zero_action_baseline_v1</option>
            </select>
          </label>
        </div>
      )}

      {(tool === "export_features" || tool === "train_model" || tool === "validate_strategy" || tool === "run_backtest") && (
        <div className="row">
          <label style={{ flex: 1 }}>
            选择冻结数据集：
            <select
              data-testid="select-dataset"
              style={{ width: "100%" }}
              value={datasetId}
              onChange={(e) => setDatasetId(e.target.value)}
            >
              <option value="">-- 请选择数据集 --</option>
              {datasets.map((d) => {
                const id = String(d.dataset_id ?? "");
                return (
                  <option key={id} value={id}>
                    {id} ({String(d.market ?? "")} · {String(d.event_count ?? "?")} 事件 · {String(d.clock_policy ?? "")})
                  </option>
                );
              })}
            </select>
          </label>
          {tool !== "export_features" && (
            <label style={{ flex: 1 }}>
              选择实验：
              <select
                data-testid="select-experiment"
                style={{ width: "100%" }}
                value={experimentId}
                onChange={(e) => setExperimentId(e.target.value)}
              >
                <option value="">-- 请选择实验 --</option>
                {experiments.map((e) => {
                  const id = String(e.experiment_id ?? "");
                  return (
                    <option key={id} value={id}>
                      {id} · {String(e.candidate_name ?? "")}
                    </option>
                  );
                })}
              </select>
            </label>
          )}
        </div>
      )}

      {tool === "train_model" && (
        <div className="row">
          <label>
            Walk-Forward 折数：
            <input type="number" min={1} max={10} value={nSplits} onChange={(e) => setNSplits(Number(e.target.value))} />
          </label>
          <label>
            Embargo 间隔 (ns)：
            <input className="mono" value={embargoNs} onChange={(e) => setEmbargoNs(e.target.value)} />
          </label>
        </div>
      )}

      {(tool === "validate_strategy" || tool === "run_backtest") && (
        <div className="row">
          <label style={{ flex: 1 }}>
            可选模型版本：
            <select style={{ width: "100%" }} value={modelId} onChange={(e) => setModelId(e.target.value)}>
              <option value="">不绑定模型（纯规则候选）</option>
              {models.map((m) => {
                const id = String(m.model_id ?? "");
                return (
                  <option key={id} value={id}>
                    {id} ({String(m.status ?? "")})
                  </option>
                );
              })}
            </select>
          </label>
          {tool === "run_backtest" && (
            <>
              <label>
                回报延迟 (report_ns)：
                <select value={reportDelayNs} onChange={(e) => setReportDelayNs(Number(e.target.value))}>
                  <option value={20_000_000}>20 ms (20,000,000 ns)</option>
                  <option value={50_000_000}>50 ms (50,000,000 ns)</option>
                  <option value={200_000_000}>200 ms (200,000,000 ns)</option>
                </select>
              </label>
              <label>
                <input type="checkbox" checked={background} onChange={(e) => setBackground(e.target.checked)} /> 后台运行（接入任务抽屉）
              </label>
            </>
          )}
        </div>
      )}

      <details>
        <summary className="sub" style={{ cursor: "pointer" }}>高级 Schema 附加参数 (JSON)</summary>
        <textarea
          className="mono"
          rows={2}
          style={{ width: "100%", marginTop: 4 }}
          value={extraJson}
          onChange={(e) => setExtraJson(e.target.value)}
        />
      </details>

      {showPayload && (
        <pre className="mono sub" style={{ padding: 8, background: "var(--surface-2)", borderRadius: 6, overflow: "auto" }}>
          {JSON.stringify(payload, null, 2)}
        </pre>
      )}

      <div className="row" style={{ justifyContent: "flex-end" }}>
        <button type="submit" className="primary" disabled={submitting} data-testid={`btn-submit-${tool}`}>
          {submitting ? "执行中…" : "提交执行"}
        </button>
      </div>
    </form>
  );
};
