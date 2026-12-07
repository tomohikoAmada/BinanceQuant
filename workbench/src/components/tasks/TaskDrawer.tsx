/**
 * Non-modal Right Task Drawer (M-WB3 3.4 / A3 / C14 / Invariant #5):
 * - Reconciles per `task.id` with React.memo rows so buttons NEVER flicker or miss clicks during updates.
 * - Strictly separates "收起抽屉" from "取消任务", and "正在停止…" from "已停止".
 * - Enforces cross-session `job.spec` reopen (NEVER silently falls back to mutated form for spec-less legacy jobs!).
 */
import React, { memo, useMemo, useState } from "react";
import { useWorkbenchStore } from "../../stores/workbenchStore";
import { useTaskStore } from "../../stores/taskStore";
import { useToastStore } from "../../stores/toastStore";
import {
  cancelBackgroundTask,
  mcpCallTool,
  startArchiveIndexTask,
} from "../../tauri/commands";
import { formatBytes, type BackgroundTaskSnapshot } from "../../types";
import { statusLabel } from "../../i18n/zhCN";
import { sanitizeError } from "../../utils/format";

type FilterKind = "all" | "active" | "failed" | "completed";

export function resolvePersistedJobSpec(jobObj: Record<string, unknown>): {
  revisionId: string;
  market: string;
  symbol: string;
  streams: string[];
  startUtcNs: string | null;
  endUtcNs: string | null;
} | null {
  const spec = jobObj.spec && typeof jobObj.spec === "object" ? (jobObj.spec as Record<string, unknown>) : null;
  if (!spec) return null;
  const rev = String(spec.revision_id ?? jobObj.revision_id ?? "").trim();
  const market = String(spec.market ?? "").trim();
  const symbols = Array.isArray(spec.symbols) ? spec.symbols.map((s) => String(s).trim().toUpperCase()).filter(Boolean) : [];
  const streams = Array.isArray(spec.requested_streams)
    ? spec.requested_streams.map((s) => String(s).trim()).filter(Boolean)
    : [];
  if (!market || symbols.length === 0 || streams.length === 0) return null;
  return {
    revisionId: rev,
    market,
    symbol: symbols[0],
    streams,
    startUtcNs: typeof spec.start_utc_ns === "string" && spec.start_utc_ns ? spec.start_utc_ns : null,
    endUtcNs: typeof spec.end_utc_ns === "string" && spec.end_utc_ns ? spec.end_utc_ns : null,
  };
}

const LocalTaskCard = memo(function LocalTaskCard({
  task,
  onCancel,
  onOpenMarket,
}: {
  task: BackgroundTaskSnapshot;
  onCancel: (id: string) => void;
  onOpenMarket: (task: BackgroundTaskSnapshot) => void;
}) {
  const isActive = ["queued", "running"].includes(task.state);
  const isStopping = task.state === "cancel_requested";
  return (
    <div className="task-card" data-testid={`task-row-${task.id}`}>
      <div className="row" style={{ justifyContent: "space-between" }}>
        <strong>{task.operation}</strong>
        <span
          className={`tag ${
            task.state === "completed"
              ? "ok"
              : task.state === "failed" || task.state === "interrupted"
                ? "err"
                : isActive || isStopping
                  ? "info"
                  : "neutral"
          }`}
        >
          {statusLabel(task.state)}
        </span>
      </div>
      <div className="sub mono">{task.scope} · {task.stage}</div>
      {task.total && task.total > 0 ? (
        <progress value={task.completed} max={task.total} style={{ width: "100%" }} />
      ) : null}
      {task.error && <div className="down" style={{ fontSize: 11 }}>{task.error}</div>}
      <div className="row">
        {isActive && task.cancel_capability !== "none" && (
          <button className="sm danger" onClick={() => onCancel(task.id)} data-testid={`btn-cancel-${task.id}`}>
            取消任务
          </button>
        )}
        {isStopping && <span className="sub">正在停止…</span>}
        {task.state === "completed" && (
          <button className="sm primary" onClick={() => onOpenMarket(task)}>
            在行情中打开
          </button>
        )}
      </div>
    </div>
  );
});

export const TaskDrawer: React.FC = () => {
  const {
    cfg,
    dataRoot,
    workspaceRoot,
    online,
    taskDrawerOpen,
    trackedResearchJobIds,
    setTaskDrawerOpen,
    setPage,
    setMarketSymbol,
    setRevisionId,
    setWindow,
  } = useWorkbenchStore();
  const { tasksById, recorderJobs, refreshExternal } = useTaskStore();
  const { pushSuccess, pushError } = useToastStore();

  const [filter, setFilter] = useState<FilterKind>("all");

  const localTasks = useMemo(() => {
    const list = Object.values(tasksById).filter((t) => t.provider === "local_rust" || t.provider === "research_mcp");
    return list
      .filter((t) => {
        if (filter === "active") return ["queued", "running", "cancel_requested"].includes(t.state);
        if (filter === "failed") return t.state === "failed" || t.state === "interrupted";
        if (filter === "completed") return t.state === "completed";
        return true;
      })
      .sort((a, b) => b.started_at_ms - a.started_at_ms);
  }, [tasksById, filter]);

  const filteredRecJobs = useMemo(() => {
    return recorderJobs.filter((j) => {
      const st = String(j.state ?? j.status ?? "").toLowerCase();
      if (filter === "active") return ["queued", "running", "in_progress"].includes(st);
      if (filter === "failed") return st === "failed";
      if (filter === "completed") return st === "completed" || st === "succeeded";
      return true;
    });
  }, [recorderJobs, filter]);

  if (!taskDrawerOpen) return null;

  const handleRefresh = () => {
    if (!cfg) return;
    void refreshExternal({
      cfg,
      dataRoot,
      workspaceRoot,
      offline: !online,
      researchJobIds: trackedResearchJobIds,
    });
  };

  const handleCancelLocal = async (taskId: string) => {
    try {
      await cancelBackgroundTask(taskId);
      pushSuccess("已请求停止任务");
    } catch (e) {
      pushError(sanitizeError(e, "CANCEL_TASK_ERROR"));
    }
  };

  const handleCancelRecorder = async (jobId: string) => {
    if (!cfg) return;
    try {
      await mcpCallTool({
        server: "recorder",
        cfg,
        dataRoot,
        workspaceRoot,
        toolName: "manage_local_cache",
        arguments: { action: "cancel", job_id: jobId, offline: !online },
      });
      pushSuccess(`已请求取消下载任务 ${jobId}`);
      handleRefresh();
    } catch (e) {
      pushError(sanitizeError(e, "CANCEL_REC_ERROR"));
    }
  };

  const handleResumeRecorder = async (jobId: string) => {
    if (!cfg) return;
    if (!online) {
      pushError({
        code: "OFFLINE_BLOCKED",
        summary: "离线模式下禁止恢复远端下载，请先切换为在线模式。",
        detail: `job_id=${jobId}`,
      });
      return;
    }
    try {
      await mcpCallTool({
        server: "recorder",
        cfg,
        dataRoot,
        workspaceRoot,
        toolName: "manage_local_cache",
        arguments: { action: "resume", job_id: jobId, offline: false },
      });
      pushSuccess(`已恢复下载任务 ${jobId}`);
      handleRefresh();
    } catch (e) {
      pushError(sanitizeError(e, "RESUME_REC_ERROR"));
    }
  };

  const handleIndexFromJob = async (jobObj: Record<string, unknown>) => {
    if (!cfg) return;
    const jid = String(jobObj.job_id ?? jobObj.id ?? "");
    const resolved = resolvePersistedJobSpec(jobObj);
    if (!resolved) {
      // Doc 22 Item 5 invariant: MUST refuse silent fallback to current form for spec-less legacy jobs!
      pushError({
        code: "MISSING_PERSISTED_JOB_SPEC",
        summary: `任务 ${jid} 缺少持久化规格，禁止静默回退当前表单参数，请重新发起下载或手动指定范围。`,
        detail: JSON.stringify(jobObj),
      });
      return;
    }
    try {
      const exportScript = cfg.default_research_script.replace(/bq_research_mcp\.py$/, "bq_export_archive_jsonl.py");
      await startArchiveIndexTask({
        dataRoot,
        revisionId: resolved.revisionId || null,
        market: resolved.market,
        symbol: resolved.symbol,
        streams: resolved.streams,
        startUtcNs: resolved.startUtcNs,
        endUtcNs: resolved.endUtcNs,
        pythonBin: cfg.default_python_bin,
        exportScript,
        appendExisting: true,
      });
      pushSuccess(`已按持久化规格启动建索引：${resolved.market.toUpperCase()} ${resolved.symbol}`);
    } catch (e) {
      pushError(sanitizeError(e, "INDEX_FROM_JOB_ERROR"));
    }
  };

  const handleOpenInMarket = (task: BackgroundTaskSnapshot) => {
    const ref = (task.result_ref ?? {}) as Record<string, unknown>;
    if (typeof ref.revision_id === "string" && ref.revision_id) setRevisionId(ref.revision_id);
    if (typeof ref.market === "string" && typeof ref.symbol === "string") {
      setMarketSymbol(ref.market.toLowerCase().includes("spot") ? "SPOT" : "USD_M", ref.symbol);
    }
    setPage("market");
  };

  const handleOpenJobInMarket = (jobObj: Record<string, unknown>) => {
    const resolved = resolvePersistedJobSpec(jobObj);
    if (!resolved) return;
    if (resolved.revisionId) setRevisionId(resolved.revisionId);
    setMarketSymbol(resolved.market.toLowerCase().includes("spot") ? "SPOT" : "USD_M", resolved.symbol);
    if (resolved.startUtcNs && resolved.endUtcNs) {
      setWindow("custom", resolved.startUtcNs, resolved.endUtcNs);
    }
    setPage("market");
  };

  return (
    <aside className="task-drawer" aria-label="后台任务中心" data-testid="task-drawer">
      <div className="row" style={{ justifyContent: "space-between" }}>
        <h2 style={{ margin: 0, fontSize: 15 }}>任务中心</h2>
        <div className="row">
          <button className="sm" onClick={handleRefresh}>刷新</button>
          <button className="sm" onClick={() => setTaskDrawerOpen(false)} data-testid="btn-collapse-tasks">
            收起抽屉
          </button>
        </div>
      </div>

      <div className="segmented" role="tablist" aria-label="任务筛选">
        {(
          [
            ["all", "全部"],
            ["active", "运行中"],
            ["failed", "失败"],
            ["completed", "已完成"],
          ] as Array<[FilterKind, string]>
        ).map(([id, label]) => (
          <button key={id} aria-pressed={filter === id} onClick={() => setFilter(id)}>
            {label}
          </button>
        ))}
      </div>

      <div className="task-list" role="status" aria-live="polite">
        <div className="sub"><strong>本地索引与研究作业</strong></div>
        {localTasks.map((t) => (
          <LocalTaskCard
            key={t.id}
            task={t}
            onCancel={(id) => void handleCancelLocal(id)}
            onOpenMarket={handleOpenInMarket}
          />
        ))}
        {localTasks.length === 0 && <div className="sub">当前筛选下无本地或研究任务。</div>}

        <div className="sub" style={{ marginTop: 8 }}><strong>归档下载任务</strong></div>
        {filteredRecJobs.map((j) => {
          const jid = String(j.job_id ?? j.id ?? "");
          const st = String(j.state ?? j.status ?? "unknown");
          const stLow = st.toLowerCase();
          const isActive = ["queued", "running", "in_progress"].includes(stLow);
          const isDone = stLow === "completed" || stLow === "succeeded";
          const canResume = ["cancelled", "canceled", "failed"].includes(stLow);
          const spec = resolvePersistedJobSpec(j);
          return (
            <div key={jid} className="task-card" data-testid={`rec-job-${jid}`}>
              <div className="row" style={{ justifyContent: "space-between" }}>
                <span className="mono" style={{ fontWeight: 600 }}>{jid}</span>
                <span className={`tag ${isDone ? "ok" : stLow === "failed" ? "err" : isActive ? "info" : "neutral"}`}>
                  {statusLabel(st)}
                </span>
              </div>
              <div className="sub mono">
                {spec
                  ? `${spec.market.toUpperCase()} ${spec.symbol} [${spec.streams.join(",")}] · 修订 ${spec.revisionId || "—"}`
                  : "旧任务（无持久化规格，禁止静默回退表单）"}
              </div>
              <div className="sub mono">
                对象 {String(j.completed_items ?? 0)}/{String(j.total_items ?? "?")} · 已校验 {formatBytes(Number(j.completed_bytes ?? 0))}
              </div>
              <div className="row">
                {isActive && (
                  <button className="sm danger" onClick={() => void handleCancelRecorder(jid)}>
                    取消任务
                  </button>
                )}
                {canResume && (
                  <button className="sm primary" onClick={() => void handleResumeRecorder(jid)}>
                    恢复下载
                  </button>
                )}
                {isDone && (
                  <>
                    <button
                      className="sm primary"
                      data-testid={`btn-index-job-${jid}`}
                      onClick={() => void handleIndexFromJob(j)}
                    >
                      安全确认并建索引
                    </button>
                    {spec && (
                      <button className="sm" onClick={() => handleOpenJobInMarket(j)}>
                        在行情中打开
                      </button>
                    )}
                  </>
                )}
              </div>
            </div>
          );
        })}
        {filteredRecJobs.length === 0 && <div className="sub">当前筛选下无归档下载任务。</div>}
      </div>
    </aside>
  );
};
