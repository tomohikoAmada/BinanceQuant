import type { ClockMode, PageId, ReplayTrackMode, ThemePreference, ViewMode } from "./types";

export const ZH = {
  appTitle: "Binance 量化研究工作台",
  pages: {
    market_overview: "行情总览",
    market_replay: "行情回放",
    research_workspace: "研究与运行",
    data_catalog: "数据目录",
    history_compare: "历史与对比",
  } as Record<PageId, string>,
  clock: {
    strategy_visible: "策略可见时间（接收时钟）",
    exchange_diagnostic: "交易所事件时间（仅诊断）",
  } as Record<ClockMode, string>,
  viewMode: {
    historical_full_window: "历史全窗",
    causal_replay: "因果游标回放",
  } as Record<ViewMode, string>,
  tracks: {
    l2_orderbook: "L2 十档盘口",
    trade_klines: "真实成交 K 线",
    quote_mid: "盘口中间价轨迹",
  } as Record<ReplayTrackMode, string>,
  theme: {
    system: "跟随系统",
    light: "浅色",
    dark: "深色",
  } as Record<ThemePreference, string>,
  statusLabel: {
    OK: "正常",
    OK_WITH_WARNINGS: "正常（含告警）",
    EMPTY: "空目录",
    EMPTY_REAL_DATA: "空数据",
    DEGRADED: "部分损坏",
    BLOCKED: "已阻断",
    CONFLICT: "版本冲突",
    FAILED: "失败",
    COMPLETED: "已完成",
    SUCCEEDED: "已完成",
    QUEUED: "已排队",
    RUNNING: "运行中",
    CANCEL_REQUESTED: "正在停止",
    CANCELED: "已停止",
    CANCELLED: "已取消",
    INTERRUPTED: "已中断",
    FROZEN: "已冻结",
    INSUFFICIENT_COVERAGE: "覆盖不完整",
    REJECTED_PRESERVED_EXISTING: "已拒收（保留旧索引）",
    REJECTED_NO_VALID_ROWS: "无有效记录",
    LEGACY_REBUILD_REQUIRED: "旧索引需重建",
    NO_ORDERBOOK: "无盘口数据",
    MISSING_EXCHANGE_TIME: "缺少交易所时间戳",
    BEFORE_FIRST_FRAME: "早于首帧盘口",
    STALE_OUT_OF_WINDOW: "当前时段无新鲜盘口",
    GAP_CLEARED: "断流已清空",
    NOT_TESTED: "未测试",
    INSUFFICIENT: "数据不足",
  } as Record<string, string>,
};

export function zhStatus(raw: string | null | undefined): string {
  if (!raw) return "未知";
  const key = raw.trim().toUpperCase();
  return ZH.statusLabel[key] ?? raw;
}
