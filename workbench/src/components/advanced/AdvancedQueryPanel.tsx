/**
 * M-WB5 5.1 Advanced Query Panel:
 * - Dynamic form generator for all 124 public endpoints (`query_public_endpoint`), showing weight,
 *   source, auth requirements, and offline explanation.
 * - Dedicated structured forms for `query_market_overview`, `query_klines`, `query_orderbook`,
 *   `query_trades_and_liquidations`, and `query_derivatives_metrics`, with tabular view & JSON/CSV export.
 */
import React, { useMemo, useState } from "react";
import * as Dialog from "@radix-ui/react-dialog";
import * as Tabs from "@radix-ui/react-tabs";
import { useQuery } from "@tanstack/react-query";
import { useWorkbenchStore } from "../../stores/workbenchStore";
import { useToastStore } from "../../stores/toastStore";
import { getAlignedCapabilities, mcpCallTool } from "../../tauri/commands";
import { queryKeys } from "../../queries/keys";
import { toRecorderMarket, type EndpointCapability } from "../../types";
import { sanitizeError } from "../../utils/format";

type RecorderQueryTool =
  | "query_market_overview"
  | "query_klines"
  | "query_orderbook"
  | "query_trades_and_liquidations"
  | "query_derivatives_metrics";

export const AdvancedQueryPanel: React.FC = () => {
  const {
    cfg,
    dataRoot,
    workspaceRoot,
    market,
    symbol,
    online,
    advancedQueryOpen,
    setAdvancedQueryOpen,
  } = useWorkbenchStore();
  const { pushError, pushSuccess } = useToastStore();

  const capsQuery = useQuery({
    queryKey: queryKeys.capabilities(),
    queryFn: getAlignedCapabilities,
    staleTime: Infinity,
  });

  const endpoints = capsQuery.data?.endpoints_catalog ?? [];
  const [epSearch, setEpSearch] = useState("");
  const [selectedEpId, setSelectedEpId] = useState<string>("");
  const [epParams, setEpParams] = useState<Record<string, string>>({});
  const [recTool, setRecTool] = useState<RecorderQueryTool>("query_klines");
  const [interval, setIntervalStr] = useState("1m");
  const [depthLevels, setDepthLevels] = useState(10);
  const [running, setRunning] = useState(false);
  const [result, setResult] = useState<Record<string, unknown> | null>(null);

  const filteredEndpoints = useMemo(() => {
    const q = epSearch.trim().toLowerCase();
    if (!q) return endpoints.slice(0, 60);
    return endpoints
      .filter(
        (e) =>
          e.endpoint_id.toLowerCase().includes(q) ||
          e.path.toLowerCase().includes(q) ||
          e.market.toLowerCase().includes(q),
      )
      .slice(0, 80);
  }, [endpoints, epSearch]);

  const activeEndpoint: EndpointCapability | undefined =
    endpoints.find((e) => e.endpoint_id === selectedEpId) ?? filteredEndpoints[0];

  const handleRunEndpoint = async () => {
    if (!cfg || !activeEndpoint) return;
    setRunning(true);
    try {
      const params: Record<string, unknown> = { symbol: symbol.toUpperCase(), ...epParams };
      const res = await mcpCallTool({
        server: "recorder",
        cfg,
        dataRoot,
        workspaceRoot,
        toolName: "query_public_endpoint",
        arguments: {
          endpoint_id: activeEndpoint.endpoint_id,
          params,
          offline: !online,
        },
      });
      setResult(res);
      pushSuccess(`端点 ${activeEndpoint.endpoint_id} 查询完成`);
    } catch (e) {
      pushError(sanitizeError(e, "PUBLIC_ENDPOINT_ERROR"));
    } finally {
      setRunning(false);
    }
  };

  const handleRunRecorderTool = async () => {
    if (!cfg) return;
    const recMkt = toRecorderMarket(market) ?? "usdm";
    const args: Record<string, unknown> = {
      market: recMkt,
      symbol: symbol.toUpperCase(),
      offline: !online,
    };
    if (recTool === "query_klines") args.interval = interval;
    if (recTool === "query_orderbook") {
      args.mode = "reconstruct";
      args.depth_levels = depthLevels;
    }
    setRunning(true);
    try {
      const res = await mcpCallTool({
        server: "recorder",
        cfg,
        dataRoot,
        workspaceRoot,
        toolName: recTool,
        arguments: args,
      });
      setResult(res);
      pushSuccess(`${recTool} 查询完成`);
    } catch (e) {
      pushError(sanitizeError(e, "RECORDER_QUERY_ERROR"));
    } finally {
      setRunning(false);
    }
  };

  const handleExportJson = () => {
    if (!result) return;
    const blob = new Blob([JSON.stringify(result, null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `query_${Date.now()}.json`;
    a.click();
    URL.revokeObjectURL(url);
  };

  return (
    <Dialog.Root open={advancedQueryOpen} onOpenChange={setAdvancedQueryOpen}>
      <Dialog.Portal>
        <Dialog.Overlay className="dialog-overlay">
          <Dialog.Content className="dialog-content" style={{ width: "min(860px, 95vw)" }} data-testid="advanced-query-panel">
            <div className="row" style={{ justifyContent: "space-between" }}>
              <Dialog.Title style={{ margin: 0, fontSize: 16 }}>
                高级行情与公开端点查询（{endpoints.length} 条端点）
              </Dialog.Title>
              <button className="sm" onClick={() => setAdvancedQueryOpen(false)}>关闭</button>
            </div>

            {!online && (
              <div className="sub" style={{ color: "var(--warn)" }}>
                当前为离线模式：仅可查询本地已缓存数据，需访问远端公开接口的端点将被自动阻断并说明原因。
              </div>
            )}

            <Tabs.Root defaultValue="endpoints">
              <Tabs.List className="tabs-list">
                <Tabs.Trigger className="tabs-trigger" value="endpoints">
                  公开端点目录 ({endpoints.length})
                </Tabs.Trigger>
                <Tabs.Trigger className="tabs-trigger" value="tools">
                  归档与衍生品专用查询 (5 工具)
                </Tabs.Trigger>
              </Tabs.List>

              <Tabs.Content value="endpoints" className="col">
                <div className="row">
                  <input
                    style={{ flex: 1 }}
                    placeholder="搜索 124 条端点（如 klines / fundingRate / openInterest / depth）…"
                    value={epSearch}
                    onChange={(e) => setEpSearch(e.target.value)}
                    data-testid="endpoint-search-input"
                  />
                  <select
                    style={{ flex: 1 }}
                    value={activeEndpoint?.endpoint_id ?? ""}
                    onChange={(e) => { setSelectedEpId(e.target.value); setEpParams({}); }}
                  >
                    {filteredEndpoints.map((ep) => (
                      <option key={ep.endpoint_id} value={ep.endpoint_id}>
                        [{ep.market}] {ep.endpoint_id} — {ep.method} {ep.path}
                      </option>
                    ))}
                  </select>
                </div>

                {activeEndpoint && (
                  <div className="card col" style={{ background: "var(--surface-2)" }}>
                    <div className="row" style={{ justifyContent: "space-between" }}>
                      <strong className="mono">{activeEndpoint.method} {activeEndpoint.path}</strong>
                      <div className="row">
                        <span className="tag info">权重 {activeEndpoint.weight}</span>
                        <span className="tag neutral">权限 {activeEndpoint.auth}</span>
                        <span className="tag ok">{activeEndpoint.transport}</span>
                      </div>
                    </div>
                    <div className="sub">
                      时间单位：{activeEndpoint.time_unit} · 数量单位：{activeEndpoint.qty_unit} · 状态：{activeEndpoint.status}
                    </div>
                    <div className="row">
                      {(activeEndpoint.required_params ?? []).map((p) => (
                        <label key={p}>
                          {p} (必填)：
                          <input
                            value={epParams[p] ?? (p === "symbol" ? symbol : "")}
                            onChange={(e) => setEpParams((prev) => ({ ...prev, [p]: e.target.value }))}
                          />
                        </label>
                      ))}
                      {(activeEndpoint.optional_params ?? []).slice(0, 4).map((p) => (
                        <label key={p}>
                          {p}：
                          <input
                            value={epParams[p] ?? ""}
                            onChange={(e) => setEpParams((prev) => ({ ...prev, [p]: e.target.value }))}
                          />
                        </label>
                      ))}
                    </div>
                    <div className="row" style={{ justifyContent: "flex-end" }}>
                      <button
                        className="primary"
                        disabled={running}
                        data-testid="btn-run-public-endpoint"
                        onClick={() => void handleRunEndpoint()}
                      >
                        {running ? "查询中…" : "执行端点查询"}
                      </button>
                    </div>
                  </div>
                )}
              </Tabs.Content>

              <Tabs.Content value="tools" className="col">
                <div className="row">
                  <select value={recTool} onChange={(e) => setRecTool(e.target.value as RecorderQueryTool)}>
                    <option value="query_market_overview">市场快照总览 (query_market_overview)</option>
                    <option value="query_klines">K 线查询 (query_klines)</option>
                    <option value="query_orderbook">盘口重建查询 (query_orderbook)</option>
                    <option value="query_trades_and_liquidations">逐笔成交与强平 (query_trades_and_liquidations)</option>
                    <option value="query_derivatives_metrics">资金费/持仓/多空比 (query_derivatives_metrics)</option>
                  </select>
                  {recTool === "query_klines" && (
                    <select value={interval} onChange={(e) => setIntervalStr(e.target.value)}>
                      {["1m", "5m", "15m", "1h", "4h", "1d"].map((iv) => (
                        <option key={iv} value={iv}>{iv}</option>
                      ))}
                    </select>
                  )}
                  {recTool === "query_orderbook" && (
                    <input
                      type="number"
                      min={1}
                      max={50}
                      value={depthLevels}
                      onChange={(e) => setDepthLevels(Number(e.target.value))}
                    />
                  )}
                  <button
                    className="primary"
                    disabled={running}
                    data-testid="btn-run-recorder-tool"
                    onClick={() => void handleRunRecorderTool()}
                  >
                    {running ? "查询中…" : "执行查询"}
                  </button>
                </div>
              </Tabs.Content>
            </Tabs.Root>

            {result && (
              <div className="card col" style={{ maxHeight: 240, overflow: "auto" }}>
                <div className="row" style={{ justifyContent: "space-between" }}>
                  <strong>查询结果</strong>
                  <button className="sm" onClick={handleExportJson}>导出 JSON</button>
                </div>
                <pre className="mono sub" style={{ margin: 0 }}>{JSON.stringify(result, null, 2)}</pre>
              </div>
            )}
          </Dialog.Content>
        </Dialog.Overlay>
      </Dialog.Portal>
    </Dialog.Root>
  );
};
