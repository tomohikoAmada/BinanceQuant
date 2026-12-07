/**
 * Permanent ContextBar (M-WB1 1.1 / 1.2 / C1 / C2):
 * Always shows Data Root (with recent <=10 dropdown), Workspace, Market/Symbol (⌘K),
 * Time Window presets, Clock mode, Timezone, Online/Offline status, and Task Indicator.
 */
import React from "react";
import * as DropdownMenu from "@radix-ui/react-dropdown-menu";
import { useWorkbenchStore } from "../../stores/workbenchStore";
import { useTaskStore } from "../../stores/taskStore";
import { pickFolderDialog } from "../../tauri/commands";
import { marketLabel, t } from "../../i18n/zhCN";
import type { WindowPreset } from "../../types";

const WINDOW_PRESETS: Array<{ id: WindowPreset; label: string }> = [
  { id: "15m", label: "15 分钟" },
  { id: "1h", label: "1 小时" },
  { id: "4h", label: "4 小时" },
  { id: "1d", label: "1 天" },
  { id: "all", label: "全部" },
];

export const ContextBar: React.FC = () => {
  const {
    dataRoot,
    workspaceRoot,
    market,
    symbol,
    windowPreset,
    clock,
    timezone,
    online,
    recentDataRoots,
    taskDrawerOpen,
    setDataRoot,
    setWorkspaceRoot,
    setWindow,
    setClock,
    setTimezone,
    setOnline,
    setTaskDrawerOpen,
    setCmdPaletteOpen,
    openDownloadWizard,
  } = useWorkbenchStore();

  const tasksById = useTaskStore((s) => s.tasksById);
  const allTasks = Object.values(tasksById);
  const activeCount = allTasks.filter((x) => ["queued", "running", "cancel_requested"].includes(x.state)).length;
  const failedCount = allTasks.filter((x) => x.state === "failed" || x.state === "interrupted").length;

  const shortDir = (p: string) => {
    const segs = p.replace(/\\/g, "/").split("/").filter(Boolean);
    return segs[segs.length - 1] || p || "未选择目录";
  };

  const handleBrowseDataRoot = async () => {
    const picked = await pickFolderDialog("选择行情数据根目录", dataRoot);
    if (picked) setDataRoot(picked);
  };

  const handleBrowseWorkspace = async () => {
    const picked = await pickFolderDialog("选择研究工作区目录", workspaceRoot);
    if (picked) setWorkspaceRoot(picked);
  };

  return (
    <header className="wb-ctxbar" aria-label="全局上下文栏">
      {/* Recent Data Root Dropdown */}
      <DropdownMenu.Root>
        <DropdownMenu.Trigger asChild>
          <button className="wb-ctx-pill" data-testid="ctx-data-root" title={`当前数据目录：${dataRoot}`}>
            <span>📁 {shortDir(dataRoot)}</span>
            <span aria-hidden="true">▾</span>
          </button>
        </DropdownMenu.Trigger>
        <DropdownMenu.Portal>
          <DropdownMenu.Content
            className="card"
            style={{ zIndex: 70, minWidth: 280, padding: 6 }}
            sideOffset={4}
          >
            <div className="sub" style={{ padding: "4px 8px" }}>最近打开的数据目录</div>
            {recentDataRoots.map((entry) => (
              <DropdownMenu.Item
                key={entry.path}
                onSelect={() => setDataRoot(entry.path)}
                style={{ padding: "6px 8px", cursor: "pointer", borderRadius: 4 }}
              >
                <div style={{ fontWeight: entry.path === dataRoot ? 700 : 400 }}>{entry.label}</div>
                <div className="sub mono" style={{ fontSize: 11 }}>{entry.path}</div>
              </DropdownMenu.Item>
            ))}
            <DropdownMenu.Separator style={{ height: 1, background: "var(--border)", margin: "6px 0" }} />
            <DropdownMenu.Item
              onSelect={() => void handleBrowseDataRoot()}
              style={{ padding: "6px 8px", cursor: "pointer", fontWeight: 600, color: "var(--accent)" }}
            >
              + 浏览本地目录…
            </DropdownMenu.Item>
          </DropdownMenu.Content>
        </DropdownMenu.Portal>
      </DropdownMenu.Root>

      {/* Workspace Picker */}
      <button
        className="wb-ctx-pill"
        data-testid="ctx-workspace-root"
        onClick={() => void handleBrowseWorkspace()}
        title={`当前研究工作区：${workspaceRoot}（点击切换）`}
      >
        🧪 {shortDir(workspaceRoot)}
      </button>

      {/* Market & Symbol Quick Switch (⌘K) */}
      <button
        className="wb-ctx-pill"
        data-testid="ctx-symbol-btn"
        onClick={() => setCmdPaletteOpen(true)}
        title="点击或按 ⌘K / Ctrl+K 快速切换标的、页面与目录"
      >
        <strong>{marketLabel(market)}</strong> · <span className="mono">{symbol}</span>
        <span className="sub">⌘K</span>
      </button>

      {/* Time Window Selector */}
      <select
        aria-label={t("ctx.window")}
        data-testid="ctx-window-select"
        value={windowPreset}
        onChange={(e) => setWindow(e.target.value as WindowPreset, null, null)}
        title="选择行情展示时间窗"
      >
        {WINDOW_PRESETS.map((p) => (
          <option key={p.id} value={p.id}>
            窗：{p.label}
          </option>
        ))}
        {windowPreset === "custom" && <option value="custom">窗：自定义区间</option>}
      </select>

      {/* Clock Selector */}
      <button
        className="wb-ctx-pill"
        data-testid="ctx-clock-toggle"
        onClick={() => setClock(clock === "strategy_visible" ? "exchange_diagnostic" : "strategy_visible")}
        title={
          clock === "strategy_visible"
            ? "接收时钟 (recorder_receive_utc_ns)：按首次可见时间排序，严格无前视。点击切换交易所诊断时钟"
            : "交易所诊断时钟 (exchange_event_diagnostic)：按交易所事件时间观察，缺时间戳时留空"
        }
      >
        ⏱ {clock === "strategy_visible" ? t("ctx.clock.receive") : t("ctx.clock.exchange")}
      </button>

      {/* Timezone */}
      <button
        className="wb-ctx-pill"
        data-testid="ctx-tz-toggle"
        onClick={() => setTimezone(timezone === "UTC" ? "Local" : "UTC")}
        title="切换 UTC / 本地时区显示"
      >
        {timezone === "UTC" ? "UTC" : "本地时区"}
      </button>

      <div className="wb-ctx-spacer" />

      {/* Online / Offline Status */}
      <button
        className={`tag ${online ? "ok" : "neutral"}`}
        data-testid="ctx-online-toggle"
        onClick={() => setOnline(!online)}
        title={online ? "在线模式：允许访问远端数据源（点击切回离线）" : "离线模式：严格零网络请求（下载时可使用单次联网授权）"}
      >
        ● {online ? t("ctx.online") : t("ctx.offline")}
      </button>

      {/* Download Shortcut */}
      <button
        className="sm primary"
        data-testid="btn-open-download"
        onClick={() => openDownloadWizard()}
        title="打开下载与智能补齐向导"
      >
        下载数据
      </button>

      {/* Task Drawer Toggle */}
      <button
        className="sm"
        data-testid="btn-open-tasks"
        aria-pressed={taskDrawerOpen}
        onClick={() => setTaskDrawerOpen(!taskDrawerOpen)}
        title="打开右侧后台任务抽屉"
      >
        ⟳ {t("ctx.tasks")}
        {activeCount > 0 && <span className="tag info" style={{ marginLeft: 4 }}>{activeCount}</span>}
        {failedCount > 0 && <span className="tag err" style={{ marginLeft: 4 }}>{failedCount}</span>}
      </button>
    </header>
  );
};
