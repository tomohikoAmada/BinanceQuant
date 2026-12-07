/**
 * M-WB4 Runs & Compare Page (4.5 / 4.6 / 4.7 / T5):
 * - Filterable `list_runs` table with multi-select for `compare_runs`
 * - `get_run` detail: KPI metrics + Lightweight Charts pre-fee/post-fee equity curve (click drills to Market!)
 * - Virtualized (`@tanstack/react-virtual`) paginated `read_artifact` viewer (`fills / orders / decisions / ledger / metrics`)
 * - 4-level `compare_runs` diff (manifest diff first, then input/decision/fill/cash + comparability flag)
 */
import React, { useEffect, useMemo, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { useVirtualizer } from "@tanstack/react-virtual";
import { ColorType, LineSeries, createChart, type UTCTimestamp } from "lightweight-charts";
import { useWorkbenchStore } from "../stores/workbenchStore";
import { useToastStore } from "../stores/toastStore";
import { mcpCallTool } from "../tauri/commands";
import { queryKeys } from "../queries/keys";
import { getChartPalette } from "../theme";
import { statusLabel } from "../i18n/zhCN";
import { sanitizeError } from "../utils/format";

const ARTIFACT_KINDS = [
  { id: "fills", label: "成交明细" },
  { id: "orders", label: "订单记录" },
  { id: "decisions", label: "策略决策" },
  { id: "ledger", label: "账本变动" },
  { id: "metrics", label: "运行指标" },
];

export const RunsPage: React.FC = () => {
  const {
    cfg,
    dataRoot,
    workspaceRoot,
    themeResolved,
    compareRunIds,
    toggleCompareRunId,
    drillToMarketAt,
  } = useWorkbenchStore();
  const { pushError } = useToastStore();

  const [statusFilter, setStatusFilter] = useState<string>("ALL");
  const [symbolFilter, setSymbolFilter] = useState<string>("");
  const [selectedRunId, setSelectedRunId] = useState<string>("");
  const [artifactKind, setArtifactKind] = useState<string>("fills");
  const [artifactCursor, setArtifactCursor] = useState<number>(0);
  const [compareResult, setCompareResult] = useState<Record<string, unknown> | null>(null);
  const [showRaw, setShowRaw] = useState<boolean>(false);

  const equityRef = useRef<HTMLDivElement | null>(null);
  const tableParentRef = useRef<HTMLDivElement | null>(null);

  const runsQuery = useQuery({
    queryKey: queryKeys.runs(workspaceRoot),
    queryFn: () =>
      cfg
        ? mcpCallTool({
            server: "research",
            cfg,
            dataRoot,
            workspaceRoot,
            toolName: "list_runs",
            arguments: {},
          })
        : Promise.resolve({ runs: [] }),
    enabled: Boolean(cfg && workspaceRoot),
  });

  const allRuns = (runsQuery.data?.runs as Array<Record<string, unknown>> | undefined) ?? [];
  const filteredRuns = useMemo(() => {
    return allRuns.filter((r) => {
      if (statusFilter !== "ALL" && String(r.status ?? "").toUpperCase() !== statusFilter) return false;
      if (symbolFilter.trim() && !String(r.symbol ?? "").toUpperCase().includes(symbolFilter.trim().toUpperCase())) return false;
      return true;
    });
  }, [allRuns, statusFilter, symbolFilter]);

  const activeRunId = selectedRunId || String(filteredRuns[0]?.run_id ?? "");

  const detailQuery = useQuery({
    queryKey: queryKeys.runDetail(workspaceRoot, activeRunId),
    queryFn: () =>
      cfg && activeRunId
        ? mcpCallTool({
            server: "research",
            cfg,
            dataRoot,
            workspaceRoot,
            toolName: "get_run",
            arguments: { run_id: activeRunId },
          })
        : Promise.resolve(null),
    enabled: Boolean(cfg && activeRunId),
  });

  const artifactQuery = useQuery({
    queryKey: ["run_artifact", workspaceRoot, activeRunId, artifactKind, artifactCursor],
    queryFn: () =>
      cfg && activeRunId
        ? mcpCallTool({
            server: "research",
            cfg,
            dataRoot,
            workspaceRoot,
            toolName: "read_artifact",
            arguments: { run_id: activeRunId, kind: artifactKind, cursor: artifactCursor, limit: 100 },
          })
        : Promise.resolve({ rows: [], total: 0 }),
    enabled: Boolean(cfg && activeRunId),
  });

  const artifactRows = (artifactQuery.data?.rows as Array<Record<string, unknown>> | undefined) ?? [];
  const rowVirtualizer = useVirtualizer({
    count: artifactRows.length,
    getScrollElement: () => tableParentRef.current,
    estimateSize: () => 28,
    overscan: 8,
  });

  const runObj = (detailQuery.data?.run as Record<string, unknown> | undefined) ?? filteredRuns.find((r) => r.run_id === activeRunId);
  const equityPoints = (detailQuery.data?.equity_curve as Array<{ ts_ns: string; gross_equity: number; net_equity: number; drawdown_pct?: number }> | undefined) ?? [];

  // Render pre-fee / post-fee equity curve with click-to-drill into Market workspace
  useEffect(() => {
    const el = equityRef.current;
    if (!el || equityPoints.length === 0) return;
    const pal = getChartPalette(themeResolved);
    let chart: ReturnType<typeof createChart> | null = null;
    try {
      chart = createChart(el, {
        width: Math.max(320, el.clientWidth || 600),
        height: 180,
        layout: { background: { type: ColorType.Solid, color: pal.bg }, textColor: pal.sub, attributionLogo: true },
        grid: { vertLines: { color: pal.grid }, horzLines: { color: pal.grid } },
        timeScale: { timeVisible: true, secondsVisible: true },
      });
      const grossSeries = chart.addSeries(LineSeries, { color: pal.vwap, lineWidth: 2, title: "费前权益" });
      const netSeries = chart.addSeries(LineSeries, { color: pal.up, lineWidth: 2, title: "费后净权益" });
      const bySec = new Map<number, string>();
      const grossData = equityPoints.map((pt) => {
        const sec = Number(BigInt(pt.ts_ns) / 1_000_000_000n);
        bySec.set(sec, pt.ts_ns);
        return { time: sec as UTCTimestamp, value: pt.gross_equity };
      });
      const netData = equityPoints.map((pt) => ({
        time: Number(BigInt(pt.ts_ns) / 1_000_000_000n) as UTCTimestamp,
        value: pt.net_equity,
      }));
      grossSeries.setData(grossData);
      netSeries.setData(netData);
      chart.timeScale().fitContent();
      chart.subscribeClick((param) => {
        if (typeof param.time === "number") {
          const tsNs = bySec.get(param.time);
          if (tsNs && runObj) {
            drillToMarketAt(String(runObj.market ?? "USD_M"), String(runObj.symbol ?? "BTCUSDT"), tsNs);
          }
        }
      });
    } catch {
      // jsdom without canvas
    }
    return () => {
      try {
        chart?.remove();
      } catch {
        // ignore
      }
    };
  }, [equityPoints, themeResolved, runObj, drillToMarketAt]);

  const handleCompare = async () => {
    if (!cfg || compareRunIds.length < 2) return;
    try {
      const res = await mcpCallTool({
        server: "research",
        cfg,
        dataRoot,
        workspaceRoot,
        toolName: "compare_runs",
        arguments: { run_ids: compareRunIds },
      });
      setCompareResult(res);
    } catch (e) {
      pushError(sanitizeError(e, "COMPARE_RUNS_ERROR"));
    }
  };

  return (
    <div className="col" data-testid="runs-page">
      {/* Top Filter & Registry Table */}
      <div className="card col">
        <div className="card-head">
          <h2>运行记录 ({filteredRuns.length})</h2>
          <div className="row">
            <input
              placeholder="按标的筛选（如 BTCUSDT）"
              value={symbolFilter}
              onChange={(e) => setSymbolFilter(e.target.value)}
            />
            <select value={statusFilter} onChange={(e) => setStatusFilter(e.target.value)}>
              <option value="ALL">全部状态</option>
              <option value="PASSED">已通过</option>
              <option value="FAILED">失败</option>
              <option value="BLOCKED">已拦截</option>
            </select>
            <button
              className="sm primary"
              disabled={compareRunIds.length < 2}
              onClick={() => void handleCompare()}
              data-testid="btn-compare-runs"
            >
              对比所选运行 ({compareRunIds.length})
            </button>
          </div>
        </div>
        <div style={{ maxHeight: 200, overflow: "auto" }}>
          <table className="wb-table">
            <thead>
              <tr>
                <th>对比</th>
                <th>运行 ID</th>
                <th>候选摘要</th>
                <th>市场 / 标的</th>
                <th>成交笔数</th>
                <th>净权益</th>
                <th>手续费</th>
                <th>状态</th>
              </tr>
            </thead>
            <tbody>
              {filteredRuns.map((r) => {
                const rid = String(r.run_id ?? "");
                const checked = compareRunIds.includes(rid);
                return (
                  <tr
                    key={rid}
                    style={{
                      cursor: "pointer",
                      background: rid === activeRunId ? "var(--accent-bg)" : undefined,
                    }}
                    onClick={() => {
                      setSelectedRunId(rid);
                      setArtifactCursor(0);
                    }}
                  >
                    <td onClick={(e) => e.stopPropagation()}>
                      <input
                        type="checkbox"
                        aria-label={`勾选对比 ${rid}`}
                        checked={checked}
                        onChange={() => toggleCompareRunId(rid)}
                      />
                    </td>
                    <td className="mono">{rid}</td>
                    <td className="mono">{String(r.candidate_digest ?? "—")}</td>
                    <td className="mono">{String(r.market ?? "")} · {String(r.symbol ?? "")}</td>
                    <td className="mono">{String(r.trades_count ?? "—")}</td>
                    <td className="mono">{String(r.net_equity_usdt ?? "—")}</td>
                    <td className="mono">{String(r.fees_paid_usdt ?? "—")}</td>
                    <td><span className={`tag ${String(r.status) === "PASSED" ? "ok" : "warn"}`}>{statusLabel(String(r.status ?? ""))}</span></td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </div>

      {/* Compare Result Panel */}
      {compareResult && (
        <div className="card col" data-testid="compare-runs-result">
          <div className="card-head">
            <h3>运行对比结果 ({compareRunIds.join(" vs ")})</h3>
            <span className={`tag ${compareResult.strictly_comparable ? "ok" : "err"}`}>
              {compareResult.strictly_comparable ? "可严格比较" : "不可严格比较"}
            </span>
          </div>
          {Array.isArray(compareResult.manifest_diff) && compareResult.manifest_diff.length > 0 && (
            <div>
              <div className="sub" style={{ marginBottom: 4 }}>配置与数据清单差异</div>
              <table className="wb-table">
                <thead><tr><th>字段</th><th>基准运行</th><th>对照运行</th></tr></thead>
                <tbody>
                  {(compareResult.manifest_diff as Array<Record<string, unknown>>).map((d, i) => (
                    <tr key={i}>
                      <td className="mono">{String(d.field ?? "")}</td>
                      <td className="mono">{String(d.left ?? "")}</td>
                      <td className="mono">{String(d.right ?? "")}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
          {Boolean(compareResult.metric_diff && typeof compareResult.metric_diff === "object") && (
            <div className="row">
              {Object.entries(compareResult.metric_diff as Record<string, unknown>).map(([k, v]) => (
                <div key={k} className="card" style={{ flex: 1, minWidth: 200, padding: 8 }}>
                  <div className="sub">{k}</div>
                  <div>{String(v)}</div>
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {/* Run Detail + Equity Curve + Virtualized Artifact Table */}
      {runObj && (
        <div className="card col">
          <div className="card-head">
            <div>
              <h3>运行详情 · <span className="mono">{activeRunId}</span></h3>
              <div className="sub mono">语义摘要：{String(runObj.semantic_run_digest ?? "—")}</div>
            </div>
            <div className="row">
              {equityPoints[0] && (
                <button
                  className="sm"
                  data-testid="btn-drill-market"
                  onClick={() => drillToMarketAt(String(runObj.market ?? "USD_M"), String(runObj.symbol ?? "BTCUSDT"), equityPoints[0].ts_ns)}
                >
                  回到当时行情 →
                </button>
              )}
              <button className="sm" onClick={() => setShowRaw(!showRaw)}>
                {showRaw ? "隐藏原始响应" : "查看原始响应"}
              </button>
            </div>
          </div>

          <div className="row">
            <div className="card" style={{ flex: 1, padding: 8 }}><div className="sub">费前权益</div><strong className="mono">{String(runObj.gross_equity_usdt ?? "—")}</strong></div>
            <div className="card" style={{ flex: 1, padding: 8 }}><div className="sub">费后净权益</div><strong className="mono">{String(runObj.net_equity_usdt ?? "—")}</strong></div>
            <div className="card" style={{ flex: 1, padding: 8 }}><div className="sub">手续费</div><strong className="mono">{String(runObj.fees_paid_usdt ?? "—")}</strong></div>
            <div className="card" style={{ flex: 1, padding: 8 }}><div className="sub">最大回撤</div><strong className="mono">{String(runObj.max_drawdown_pct ?? "—")}%</strong></div>
            <div className="card" style={{ flex: 1, padding: 8 }}><div className="sub">成交笔数</div><strong className="mono">{String(runObj.trades_count ?? "—")}</strong></div>
          </div>

          <div ref={equityRef} style={{ width: "100%", height: 180 }} aria-label="费前费后权益曲线" />

          <div className="row" style={{ justifyContent: "space-between" }}>
            <div className="segmented">
              {ARTIFACT_KINDS.map((k) => (
                <button
                  key={k.id}
                  aria-pressed={artifactKind === k.id}
                  onClick={() => { setArtifactKind(k.id); setArtifactCursor(0); }}
                >
                  {k.label}
                </button>
              ))}
            </div>
            <div className="row">
              <button className="sm" disabled={artifactCursor <= 0} onClick={() => setArtifactCursor(Math.max(0, artifactCursor - 100))}>上一页</button>
              <span className="sub mono">偏移 {artifactCursor} · 共 {String(artifactQuery.data?.total ?? artifactRows.length)} 行</span>
              <button className="sm" onClick={() => setArtifactCursor(artifactCursor + 100)}>下一页</button>
            </div>
          </div>

          <div ref={tableParentRef} style={{ height: 220, overflow: "auto", border: "1px solid var(--border)", borderRadius: 6 }}>
            <div style={{ height: `${rowVirtualizer.getTotalSize()}px`, position: "relative" }}>
              {rowVirtualizer.getVirtualItems().map((vRow) => {
                const row = artifactRows[vRow.index];
                return (
                  <div
                    key={vRow.key}
                    className="mono"
                    style={{
                      position: "absolute",
                      top: 0,
                      left: 0,
                      width: "100%",
                      height: `${vRow.size}px`,
                      transform: `translateY(${vRow.start}px)`,
                      display: "flex",
                      gap: 12,
                      padding: "4px 8px",
                      borderBottom: "1px solid var(--border)",
                      fontSize: 11,
                      alignItems: "center",
                    }}
                  >
                    {Object.entries(row).map(([k, v]) => (
                      <span key={k}>
                        <span className="sub">{k}:</span> {String(v)}
                      </span>
                    ))}
                  </div>
                );
              })}
              {artifactRows.length === 0 && <div className="sub" style={{ padding: 12 }}>当前产物页暂无明细行。</div>}
            </div>
          </div>

          {showRaw && (
            <pre className="mono sub" style={{ maxHeight: 200, overflow: "auto", margin: 0 }}>
              {JSON.stringify({ run: runObj, artifact: artifactQuery.data, compare: compareResult }, null, 2)}
            </pre>
          )}
        </div>
      )}
    </div>
  );
};
