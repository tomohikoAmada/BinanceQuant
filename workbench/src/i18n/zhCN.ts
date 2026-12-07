/**
 * English-keyed Simplified Chinese UI dictionary + in-app glossary (WD7 / M-WB1 1.7 / M-WB5 5.4).
 * User-facing labels avoid internal milestone codes and raw RPC names; technical identifiers remain
 * accessible inside tooltips and expandable audit drawers.
 */

export const ZH_CN = {
  "app.name": "Binance 研究工作台",
  "nav.market": "行情",
  "nav.data": "数据",
  "nav.research": "研究",
  "nav.runs": "运行记录",
  "nav.settings": "设置",

  "ctx.dataRoot": "数据目录",
  "ctx.workspaceRoot": "研究工作区",
  "ctx.symbol": "市场与标的",
  "ctx.window": "时间窗",
  "ctx.clock.receive": "接收时钟",
  "ctx.clock.exchange": "交易所时钟",
  "ctx.online": "在线",
  "ctx.offline": "离线",
  "ctx.tasks": "任务",
  "ctx.cmdPaletteHint": "命令面板 (⌘K)",

  "market.mode.browse": "浏览",
  "market.mode.replay": "回放",
  "market.mode.replayHint": "回放（只显示当时已知数据）",
  "market.action.freezeWindow": "冻结选区",
  "market.action.advancedQuery": "高级查询",
  "market.tab.orderbook": "盘口",
  "market.tab.trades": "逐笔",
  "market.tab.liquidations": "强平",
  "market.tab.stats": "统计",
  "market.bottom.takerFlow": "主动买卖流",
  "market.bottom.bigTrades": "大单散点",
  "market.bottom.top20": "大单 Top 20",
  "market.replay.play": "播放",
  "market.replay.pause": "暂停",
  "market.replay.prev": "上一步",
  "market.replay.next": "下一步",
  "market.replay.nextGap": "跳到缺口",
  "market.replay.jumpTime": "跳到时间",
  "market.replay.byEvent": "按事件",
  "market.replay.byTime": "按时间",
  "market.pause.manual": "已暂停",
  "market.pause.gap": "缺口暂停",
  "market.pause.modal": "打开面板时自动暂停",

  "data.title": "数据目录与覆盖",
  "data.onboarding.openDir": "打开本地目录",
  "data.onboarding.openDirDesc": "选择已下载的本地归档目录，立即读取修订清单与行情索引",
  "data.onboarding.download": "下载数据",
  "data.onboarding.downloadDesc": "按交易对、数据流和时间窗预览预计流量并安全下载",
  "data.onboarding.import": "导入文件",
  "data.onboarding.importDesc": "导入本地导出的 JSONL / CSV 行情文件建立只读索引",
  "data.heatmap.title": "本地覆盖热图（标的 × 日期 × 流）",
  "data.action.download": "下载数据",
  "data.action.verify": "校验归档",
  "data.action.importFiles": "导入本地文件",

  "download.title": "下载数据与智能补齐",
  "download.step.scope": "1. 选择范围",
  "download.step.preview": "2. 预览计划",
  "download.step.confirm": "3. 确认提交",
  "download.useCurrentWindow": "使用当前图表窗口",
  "download.oneShotOnline": "本次允许联网并提交",
  "download.submitOnline": "确认并开始下载",
  "download.stream.agg_trade": "聚合成交",
  "download.stream.book_ticker": "买一卖一报价 (BBO)",
  "download.stream.diff_depth": "十档深度（自动附带快照基线）",
  "download.stream.liquidation": "已观测强平",
  "download.stream.mark_price": "标记价格与资金费率",

  "tasks.title": "任务中心",
  "tasks.collapse": "收起抽屉",
  "tasks.cancel": "取消任务",
  "tasks.stopping": "正在停止…",
  "tasks.stopped": "已停止",
  "tasks.resume": "恢复下载",
  "tasks.openInMarket": "在行情中打开",
  "tasks.buildIndex": "安全确认并建索引",
  "tasks.filter.all": "全部",
  "tasks.filter.active": "运行中",
  "tasks.filter.failed": "失败",
  "tasks.filter.completed": "已完成",

  "research.title": "研究工作区",
  "research.experiments": "实验列表",
  "research.pipeline": "研究流水线",
  "research.rawResponse": "查看原始响应",
  "research.showPayload": "预览将发送的参数",

  "runs.title": "运行记录与对比",
  "runs.compare": "对比所选运行",
  "runs.drillToMarket": "回到当时行情",
  "runs.notComparable": "不可严格比较",

  "settings.title": "设置与诊断",
  "settings.appearance": "外观主题",
  "settings.toolchain": "工具链诊断",
  "settings.cache": "缓存与索引管理",
  "settings.benchmark": "独立性能基准",
  "settings.glossary": "术语帮助",
  "settings.about": "关于与第三方许可",
} as const;

export type DictKey = keyof typeof ZH_CN;

export function t(key: DictKey): string {
  return ZH_CN[key] ?? key;
}

export interface GlossaryItem {
  id: string;
  term: string;
  technicalName: string;
  summary: string;
}

export const GLOSSARY_ITEMS: GlossaryItem[] = [
  {
    id: "receive_clock",
    term: "接收时钟",
    technicalName: "recorder_receive_utc_ns / strategy_visible",
    summary: "按录制端首次收到网络包的时间排序与裁剪，严格避免未来数据泄漏，是回测和特征导出的唯一严格时钟。",
  },
  {
    id: "exchange_clock",
    term: "交易所时钟",
    technicalName: "exchange_event_diagnostic",
    summary: "按交易所撮合事件时间戳展示与分桶，用于盘口和成交诊断观察；缺少原始交易所时间时留空而不以接收时间替代。",
  },
  {
    id: "causal_replay",
    term: "回放（只显示当时已知数据）",
    technicalName: "causal_replay (visible_cutoff <= T)",
    summary: "将游标 T 之后的成交、盘口和强平全部裁剪，模拟策略在时刻 T 实际能看到的市场切片。",
  },
  {
    id: "revision",
    term: "不可变修订",
    technicalName: "revision_id + manifest_sha256",
    summary: "发布端某次快照的唯一版本标识。预览和下载锁定同一修订，确保下载与离线复现结果可逐字节追溯。",
  },
  {
    id: "coverage",
    term: "覆盖完整度",
    technicalName: "verified / missing / corrupted / pending",
    summary: "分别统计本地已逐字节校验、缺失、损坏和源端待封存的数据块，避免把未校验或部分覆盖当成完整数据。",
  },
  {
    id: "l2_bridge",
    term: "盘口基线桥接",
    technicalName: "LocalOrderBookReconstructor (SQLite v4)",
    summary: "先回溯窗口前的深度快照基线，再按交易所更新号连续桥接增量并删除零量档位，杜绝未同步增量直接入库。",
  },
  {
    id: "one_shot_online",
    term: "单次联网授权",
    technicalName: "WD6 one-shot online authorization",
    summary: "在离线模式下发起下载时，经弹窗确认目标源与预计流量后临时放行该次提交，完成后自动恢复离线状态。",
  },
];

export function statusLabel(state: string): string {
  switch (state.toLowerCase()) {
    case "queued":
      return "已排队";
    case "running":
    case "in_progress":
      return "运行中";
    case "cancel_requested":
      return "正在停止…";
    case "canceled":
    case "cancelled":
      return "已停止";
    case "completed":
    case "succeeded":
    case "passed":
      return "已完成";
    case "failed":
      return "失败";
    case "blocked":
      return "已拦截";
    case "insufficient":
    case "insufficient_coverage":
      return "覆盖不足";
    case "interrupted":
      return "已中断";
    default:
      return state || "未知";
  }
}

export function marketLabel(market: string): string {
  const m = market.trim().toLowerCase();
  if (m === "spot") return "现货";
  if (["usdm", "usd_m", "usd_m_perpetual", "um"].includes(m)) return "USD-M 永续";
  return market;
}

export function streamLabel(stream: string): string {
  switch (stream) {
    case "agg_trade":
      return "聚合成交";
    case "book_ticker":
      return "买一卖一 (BBO)";
    case "diff_depth":
      return "十档深度";
    case "liquidation":
      return "已观测强平";
    case "mark_price":
      return "标记价格";
    default:
      return stream;
  }
}
