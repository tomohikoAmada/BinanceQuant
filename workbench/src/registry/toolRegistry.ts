/**
 * Authoritative mapping from ALL 23 aligned MCP tools (7 Recorder + 16 Research)
 * to concrete M-WB React UI entrypoints (Doc 23 M-WB4/M-WB5 exit gate).
 *
 * Verified automatically in Vitest against `src/generated/capabilities.json` so
 * any added MCP tool without a live UI entrypoint fails CI immediately.
 */
import type { WorkbenchPage } from "../types";

export interface ToolUiBinding {
  tool: string;
  server: "recorder" | "research";
  page: WorkbenchPage;
  component: string;
  label: string;
}

export const TOOL_UI_REGISTRY: readonly ToolUiBinding[] = [
  // 7 Recorder tools
  { tool: "manage_local_cache", server: "recorder", page: "data", component: "DownloadWizard & TaskDrawer", label: "本地缓存校验与下载" },
  { tool: "query_market_overview", server: "recorder", page: "data", component: "AdvancedQueryPanel", label: "市场快照总览" },
  { tool: "query_klines", server: "recorder", page: "market", component: "AdvancedQueryPanel", label: "K 线归档/公开查询" },
  { tool: "query_orderbook", server: "recorder", page: "market", component: "AdvancedQueryPanel", label: "盘口深度重建查询" },
  { tool: "query_trades_and_liquidations", server: "recorder", page: "market", component: "AdvancedQueryPanel", label: "逐笔成交与强平查询" },
  { tool: "query_derivatives_metrics", server: "recorder", page: "market", component: "AdvancedQueryPanel", label: "衍生品资金费与持仓量" },
  { tool: "query_public_endpoint", server: "recorder", page: "market", component: "AdvancedQueryPanel (124 Endpoints)", label: "124 公开端点查询" },

  // 16 Research tools
  { tool: "inspect_datasets", server: "research", page: "research", component: "ResearchPage (DatasetSelector)", label: "扫描可用数据集" },
  { tool: "freeze_dataset", server: "research", page: "research", component: "ResearchPage (FreezeForm & Market Freeze CTA)", label: "冻结数据集" },
  { tool: "register_experiment", server: "research", page: "research", component: "ResearchPage (SchemaToolForm)", label: "登记实验" },
  { tool: "list_experiments", server: "research", page: "research", component: "ResearchPage (ExperimentList)", label: "实验列表" },
  { tool: "get_experiment", server: "research", page: "research", component: "ResearchPage (ExperimentDetail)", label: "实验详情" },
  { tool: "select_experiment", server: "research", page: "research", component: "ResearchPage (OptimisticSelector)", label: "切换活动实验" },
  { tool: "export_features", server: "research", page: "research", component: "ResearchPage (PipelineStep: Features)", label: "导出因果特征" },
  { tool: "train_model", server: "research", page: "research", component: "ResearchPage (PipelineStep: Train)", label: "Walk-Forward 训练" },
  { tool: "validate_strategy", server: "research", page: "research", component: "ResearchPage (PipelineStep: Validate)", label: "策略因果与流门禁验证" },
  { tool: "run_backtest", server: "research", page: "research", component: "ResearchPage (PipelineStep: Backtest)", label: "运行回测" },
  { tool: "get_job", server: "research", page: "research", component: "TaskDrawer & ResearchPage (JobPoller)", label: "查询研究作业" },
  { tool: "cancel_job", server: "research", page: "research", component: "TaskDrawer & ResearchPage (CancelJob)", label: "取消研究作业" },
  { tool: "list_runs", server: "research", page: "runs", component: "RunsPage (RunRegistryTable)", label: "运行记录列表" },
  { tool: "get_run", server: "research", page: "runs", component: "RunsPage (RunDetail & EquityCurve)", label: "运行详情与权益曲线" },
  { tool: "compare_runs", server: "research", page: "runs", component: "RunsPage (RunComparePanel)", label: "多次运行对比" },
  { tool: "read_artifact", server: "research", page: "runs", component: "RunsPage (VirtualizedArtifactTable)", label: "分页读取产物明细" },
] as const;

export const TOOL_UI_MAP = new Map<string, ToolUiBinding>(
  TOOL_UI_REGISTRY.map((b) => [b.tool, b]),
);
