import type { ClockMode, PageId, ReplayTrackMode } from "./types";

export const ZH = {
  appTitle: "币安行情与研究工作台",
  pages: {
    data_catalog: "数据与下载",
    market_replay: "行情回放",
    research_workspace: "当前研究与作业",
    history_compare: "历史与对比",
  } as Record<PageId, string>,
  clock: {
    strategy_visible: "策略可见时钟（接收时间）",
    exchange_diagnostic: "交易所时钟（仅诊断）",
  } as Record<ClockMode, string>,
  trackModes: {
    l2_orderbook: "十档盘口",
    trade_klines: "1 分钟 K 线",
    quote_mid: "报价中间价轨",
  } as Record<ReplayTrackMode, string>,
  statusLabels: {
    OK: "正常",
    DEGRADED: "已降级",
    BLOCKED: "已阻断",
    EMPTY: "无数据",
    PASSED: "已通过",
    FAILED: "失败",
    CONFLICT: "版本冲突",
    FROZEN: "已冻结",
    VERIFIED_READY: "校验通过",
    SELECTED: "已设为当前",
    LEGACY_REBUILD_REQUIRED: "旧索引需从原档重建",
    NOT_EVALUATED: "未评估",
    INSUFFICIENT_COVERAGE: "样本覆盖不足",
    HEALTHY_ZERO_TRADE: "健康空仓（0 笔成交）",
    CORRUPTED: "SHA 校验失败",
    MISSING: "本地缺失",
    GAP: "数据缺口",
    LIVE: "连续正常",
  } as Record<string, string>,
  layerLabels: {
    l2_orderbook: "十档盘口",
    trades: "逐笔成交",
    trade_klines: "成交 K 线",
    liquidations: "强平流",
    bbo_quotes: "最优买卖报价",
    bbo_csv: "CSV 报价",
    mark_price: "标记价格",
  } as Record<string, string>,
};

export function zhStatus(raw: string): string {
  const key = raw.toUpperCase();
  return ZH.statusLabels[key] ?? raw;
}

export function zhLayer(raw: string): string {
  return ZH.layerLabels[raw] ?? raw;
}
