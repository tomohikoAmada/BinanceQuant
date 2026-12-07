/**
 * M-WB4 Research Workspace (3-column layout, aligned for M-NT5a):
 * Left: Experiment list (`list_experiments`, `select_experiment` with `expected_revision` conflict UI).
 * Center: Experiment detail (`get_experiment`), 5-stage Pipeline view, Schema-driven tool forms.
 * Right: Tracked research jobs (`get_job` / `cancel_job` — NEVER calls nonexistent `list_jobs`!),
 *        recent runs, and collapsible raw audit response drawer.
 */
import React, { useEffect, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useWorkbenchStore } from "../stores/workbenchStore";
import { useToastStore } from "../stores/toastStore";
import { inspectResearchWorkspace, mcpCallTool } from "../tauri/commands";
import { queryKeys } from "../queries/keys";
import { SchemaToolForm, type ResearchPipelineTool } from "../components/research/SchemaToolForm";
import { sanitizeError } from "../utils/format";
import { statusLabel } from "../i18n/zhCN";

const PIPELINE_STEPS: Array<{ tool: ResearchPipelineTool; label: string; desc: string }> = [
  { tool: "freeze_dataset", label: "1. 冻结数据集", desc: "锁定修订与接收时钟" },
  { tool: "export_features", label: "2. 导出特征", desc: "严格 as-of 因果对齐" },
  { tool: "train_model", label: "3. 模型训练", desc: "Purged Walk-Forward" },
  { tool: "validate_strategy", label: "4. 策略验证", desc: "多门禁因果与流检查" },
  { tool: "run_backtest", label: "5. 运行回测", desc: "Nautilus 撮合与记账" },
];

export const ResearchPage: React.FC = () => {
  const {
    cfg,
    dataRoot,
    revisionId,
    workspaceRoot,
    market,
    symbol,
    clock,
    freezeDraft,
    trackedResearchJobIds,
    clearFreezeDraft,
    trackResearchJob,
    setPage,
    setTaskDrawerOpen,
  } = useWorkbenchStore();
  const { pushSuccess, pushError } = useToastStore();
  const qc = useQueryClient();

  const [activeTool, setActiveTool] = useState<ResearchPipelineTool>(freezeDraft ? "freeze_dataset" : "run_backtest");
  const [selectedExpId, setSelectedExpId] = useState<string>("");
  const [submitting, setSubmitting] = useState(false);
  const [lastRaw, setLastRaw] = useState<Record<string, unknown> | null>(null);
  const [showRaw, setShowRaw] = useState(false);
  const [conflictInfo, setConflictInfo] = useState<Record<string, unknown> | null>(null);
  const [jobStatuses, setJobStatuses] = useState<Record<string, Record<string, unknown>>>({});

  useEffect(() => {
    if (freezeDraft) setActiveTool("freeze_dataset");
  }, [freezeDraft]);

  const wsQuery = useQuery({
    queryKey: queryKeys.workspace(workspaceRoot),
    queryFn: () => inspectResearchWorkspace(workspaceRoot),
    enabled: Boolean(workspaceRoot),
  });

  const expListQuery = useQuery({
    queryKey: queryKeys.experiments(workspaceRoot),
    queryFn: () =>
      cfg
        ? mcpCallTool({
            server: "research",
            cfg,
            dataRoot,
            workspaceRoot,
            toolName: "list_experiments",
            arguments: {},
          })
        : Promise.resolve({ experiments: [] }),
    enabled: Boolean(cfg && workspaceRoot),
  });

  const experiments = (expListQuery.data?.experiments as Array<Record<string, unknown>> | undefined) ?? wsQuery.data?.experiments ?? [];
  const datasets = wsQuery.data?.datasets ?? [];
  const models: Array<Record<string, unknown>> = [];
  const runs = wsQuery.data?.runs ?? [];
  const activeSelection = (expListQuery.data?.active_selection as Record<string, unknown> | undefined) ?? {
    active_experiment_id: wsQuery.data?.active_experiment_id,
    revision: wsQuery.data?.active_revision ?? 0,
  };
  const currentExpId = selectedExpId || String(activeSelection.active_experiment_id ?? experiments[0]?.experiment_id ?? "");

  const expDetailQuery = useQuery({
    queryKey: ["research_exp_detail", workspaceRoot, currentExpId],
    queryFn: () =>
      cfg && currentExpId
        ? mcpCallTool({
            server: "research",
            cfg,
            dataRoot,
            workspaceRoot,
            toolName: "get_experiment",
            arguments: { experiment_id: currentExpId },
          })
        : Promise.resolve(null),
    enabled: Boolean(cfg && currentExpId),
  });

  const expDetail = (expDetailQuery.data?.experiment as Record<string, unknown> | undefined) ?? experiments.find((e) => e.experiment_id === currentExpId);

  const handleSelectActive = async (expId: string, expectedRev?: number) => {
    if (!cfg) return;
    try {
      const res = await mcpCallTool({
        server: "research",
        cfg,
        dataRoot,
        workspaceRoot,
        toolName: "select_experiment",
        arguments: {
          experiment_id: expId,
          ...(typeof expectedRev === "number" ? { expected_revision: expectedRev } : {}),
        },
      });
      setLastRaw(res);
      if (String(res.status ?? "").toUpperCase() === "CONFLICT") {
        setConflictInfo(res);
        pushError({
          code: "REVISION_CONFLICT",
          summary: "活动实验已被其他客户端修改，请确认是否覆盖切换。",
          detail: JSON.stringify(res),
        });
      } else {
        setConflictInfo(null);
        pushSuccess(`已切换活动实验：${expId}`);
        void qc.invalidateQueries({ queryKey: queryKeys.experiments(workspaceRoot) });
        void qc.invalidateQueries({ queryKey: queryKeys.workspace(workspaceRoot) });
      }
    } catch (e) {
      pushError(sanitizeError(e, "SELECT_EXPERIMENT_ERROR"));
    }
  };

  const handleInspectDatasets = async () => {
    if (!cfg) return;
    try {
      const res = await mcpCallTool({
        server: "research",
        cfg,
        dataRoot,
        workspaceRoot,
        toolName: "inspect_datasets",
        arguments: { data_dir: dataRoot },
      });
      setLastRaw(res);
      pushSuccess("已完成可用数据集目录核查");
      void qc.invalidateQueries({ queryKey: queryKeys.workspace(workspaceRoot) });
    } catch (e) {
      pushError(sanitizeError(e, "INSPECT_DATASETS_ERROR"));
    }
  };

  const handleRunTool = async (tool: ResearchPipelineTool, args: Record<string, unknown>) => {
    if (!cfg) return;
    setSubmitting(true);
    try {
      const res = await mcpCallTool({
        server: "research",
        cfg,
        dataRoot,
        workspaceRoot,
        toolName: tool,
        arguments: args,
      });
      setLastRaw(res);
      const st = String(res.status ?? "").toUpperCase();
      if (st === "BLOCKED" || st === "FAILED" || st === "INSUFFICIENT") {
        pushError({
          code: String(res.code ?? st),
          summary: `${tool} 返回 ${statusLabel(st)}：${String(res.message ?? res.reason ?? res.code ?? "")}`,
          detail: JSON.stringify(res, null, 2),
        });
      } else {
        pushSuccess(`${tool} 执行完成（${statusLabel(st || "OK")}）`);
        if (tool === "freeze_dataset") clearFreezeDraft();
        if (typeof res.job_id === "string" && res.job_id) {
          trackResearchJob(res.job_id);
          setTaskDrawerOpen(true);
        }
      }
      void qc.invalidateQueries({ queryKey: queryKeys.workspace(workspaceRoot) });
      void qc.invalidateQueries({ queryKey: queryKeys.experiments(workspaceRoot) });
      void qc.invalidateQueries({ queryKey: queryKeys.runs(workspaceRoot) });
    } catch (e) {
      pushError(sanitizeError(e, `${tool.toUpperCase()}_ERROR`));
    } finally {
      setSubmitting(false);
    }
  };

  const handlePollJob = async (jobId: string) => {
    if (!cfg) return;
    try {
      const res = await mcpCallTool({
        server: "research",
        cfg,
        dataRoot,
        workspaceRoot,
        toolName: "get_job",
        arguments: { job_id: jobId },
      });
      setLastRaw(res);
      const jobObj = (res.job as Record<string, unknown> | undefined) ?? res;
      setJobStatuses((prev) => ({ ...prev, [jobId]: jobObj }));
    } catch (e) {
      pushError(sanitizeError(e, "GET_JOB_ERROR"));
    }
  };

  const handleCancelJob = async (jobId: string) => {
    if (!cfg) return;
    try {
      const res = await mcpCallTool({
        server: "research",
        cfg,
        dataRoot,
        workspaceRoot,
        toolName: "cancel_job",
        arguments: { job_id: jobId },
      });
      setLastRaw(res);
      pushSuccess(`已发送停止请求：${jobId}`);
      await handlePollJob(jobId);
    } catch (e) {
      pushError(sanitizeError(e, "CANCEL_JOB_ERROR"));
    }
  };

  const allJobIds = Array.from(
    new Set([
      ...trackedResearchJobIds,
      ...(wsQuery.data?.jobs ?? []).map((j) => String(j.job_id ?? "")).filter(Boolean),
    ]),
  );

  return (
    <div className="research-grid" data-testid="research-page">
      {/* Left Column: Experiments List */}
      <section className="card col" style={{ overflowY: "auto" }}>
        <div className="card-head">
          <h2>实验列表 ({experiments.length})</h2>
          <button className="sm primary" onClick={() => setActiveTool("register_experiment")} data-testid="btn-new-experiment">
            + 新实验
          </button>
        </div>

        {conflictInfo && (
          <div className="card" style={{ borderColor: "var(--warn)", background: "var(--warn-bg)" }} data-testid="conflict-panel">
            <strong>选型版本冲突</strong>
            <div className="sub mono">
              当前活动：{String(conflictInfo.current_active_experiment_id)} (rev {String(conflictInfo.current_revision)})
            </div>
            <div className="sub mono">请求切换：{String(conflictInfo.requested_experiment_id)}</div>
            <div className="row" style={{ marginTop: 6 }}>
              <button
                className="sm primary"
                onClick={() =>
                  void handleSelectActive(
                    String(conflictInfo.requested_experiment_id),
                    Number(conflictInfo.current_revision),
                  )
                }
              >
                以最新修订确认切换
              </button>
              <button className="sm" onClick={() => setConflictInfo(null)}>保留当前</button>
            </div>
          </div>
        )}

        <div className="col">
          {experiments.map((exp) => {
            const id = String(exp.experiment_id ?? "");
            const isActive = id === String(activeSelection.active_experiment_id ?? "");
            const isSel = id === currentExpId;
            return (
              <div
                key={id}
                className="card"
                style={{
                  padding: 8,
                  cursor: "pointer",
                  borderColor: isSel ? "var(--accent)" : "var(--border)",
                  background: isSel ? "var(--accent-bg)" : "var(--surface-2)",
                }}
                onClick={() => setSelectedExpId(id)}
              >
                <div className="row" style={{ justifyContent: "space-between" }}>
                  <span className="mono" style={{ fontWeight: 600 }}>{id}</span>
                  {isActive && <span className="tag ok">活动</span>}
                </div>
                <div className="sub">{String(exp.hypothesis ?? "—")}</div>
                <div className="row" style={{ justifyContent: "space-between", marginTop: 4 }}>
                  <span className="sub mono">{String(exp.candidate_name ?? "")}</span>
                  {!isActive && (
                    <button
                      className="sm"
                      onClick={(e) => {
                        e.stopPropagation();
                        void handleSelectActive(id, Number(activeSelection.revision ?? 0));
                      }}
                    >
                      设为活动
                    </button>
                  )}
                </div>
              </div>
            );
          })}
          {experiments.length === 0 && <div className="sub">暂无实验，请点击右上角「+ 新实验」登记。</div>}
        </div>
      </section>

      {/* Center Column: Experiment Detail + 5-Stage Pipeline + Schema Form */}
      <section className="col" style={{ overflowY: "auto" }}>
        <div className="card">
          <div className="card-head">
            <div>
              <h2>{expDetail ? String(expDetail.hypothesis ?? currentExpId) : "研究流水线"}</h2>
              <div className="sub mono">
                实验 {currentExpId || "—"} · 候选 {String(expDetail?.candidate_digest ?? expDetail?.candidate_name ?? "—")} · 修订 {String(activeSelection.revision ?? 0)}
              </div>
            </div>
            <button className="sm" onClick={() => void handleInspectDatasets()} data-testid="btn-inspect-datasets">
              核查可用数据集
            </button>
          </div>
          <div className="pipeline-steps">
            {PIPELINE_STEPS.map((st) => (
              <button
                key={st.tool}
                type="button"
                className={`pipeline-step ${activeTool === st.tool ? "active" : ""}`}
                onClick={() => setActiveTool(st.tool)}
                data-testid={`pipeline-step-${st.tool}`}
              >
                <div style={{ fontWeight: 600 }}>{st.label}</div>
                <div className="sub">{st.desc}</div>
              </button>
            ))}
          </div>
        </div>

        <SchemaToolForm
          tool={activeTool}
          dataRoot={dataRoot}
          revisionId={revisionId}
          market={market}
          symbol={symbol}
          clock={clock}
          datasets={datasets}
          experiments={experiments}
          models={models}
          selectedExperimentId={currentExpId}
          freezeDraft={freezeDraft}
          submitting={submitting}
          onSubmit={handleRunTool}
        />
      </section>

      {/* Right Column: Research Jobs (get_job / cancel_job) + Recent Runs + Raw Audit */}
      <section className="col" style={{ overflowY: "auto" }}>
        <div className="card col">
          <div className="card-head">
            <h3>研究作业 ({allJobIds.length})</h3>
            <button className="sm" onClick={() => setTaskDrawerOpen(true)}>打开任务抽屉</button>
          </div>
          {allJobIds.length === 0 && <div className="sub">暂无后台研究作业。提交后台回测后可在此按 ID 查询或停止。</div>}
          {allJobIds.map((jid) => {
            const info = jobStatuses[jid] ?? wsQuery.data?.jobs.find((j) => String(j.job_id) === jid);
            const st = String(info?.status ?? "queued");
            const active = ["queued", "running", "cancel_requested"].includes(st.toLowerCase());
            return (
              <div key={jid} className="task-card">
                <div className="row" style={{ justifyContent: "space-between" }}>
                  <span className="mono">{jid}</span>
                  <span className={`tag ${st === "succeeded" ? "ok" : st === "failed" ? "err" : "info"}`}>
                    {statusLabel(st)}
                  </span>
                </div>
                <div className="row">
                  <button className="sm" onClick={() => void handlePollJob(jid)} data-testid={`btn-get-job-${jid}`}>
                    刷新状态
                  </button>
                  {active && (
                    <button className="sm danger" onClick={() => void handleCancelJob(jid)}>
                      取消作业
                    </button>
                  )}
                </div>
              </div>
            );
          })}
        </div>

        <div className="card col">
          <div className="card-head">
            <h3>最近运行 ({runs.length})</h3>
            <button className="sm" onClick={() => setPage("runs")}>全部运行记录 →</button>
          </div>
          {runs.slice(0, 5).map((r) => {
            const rid = String(r.run_id ?? "");
            return (
              <div key={rid} className="row" style={{ justifyContent: "space-between" }}>
                <span className="mono" style={{ fontSize: 11 }}>{rid}</span>
                <span className={`tag ${String(r.status).toUpperCase() === "PASSED" ? "ok" : "warn"}`}>
                  {statusLabel(String(r.status ?? ""))}
                </span>
              </div>
            );
          })}
        </div>

        <div className="card col">
          <div className="card-head">
            <h3>审计详情</h3>
            <button className="sm" onClick={() => setShowRaw(!showRaw)}>
              {showRaw ? "收起原始响应" : "查看原始响应"}
            </button>
          </div>
          {showRaw && (
            <pre className="mono sub" style={{ maxHeight: 220, overflow: "auto", margin: 0 }}>
              {lastRaw ? JSON.stringify(lastRaw, null, 2) : "尚未调用研究工具"}
            </pre>
          )}
        </div>
      </section>
    </div>
  );
};
