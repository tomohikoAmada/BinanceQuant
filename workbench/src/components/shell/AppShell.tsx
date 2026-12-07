/**
 * M-WB1 Application Shell:
 * - Permanent left navigation (行情 / 数据 / 研究 / 运行记录 / 设置) + ContextBar
 * - Global keyboard shortcuts: ⌘/Ctrl+K (Command Palette), ⌘/Ctrl+1..5 (Page switch), ? (Shortcut Help)
 * - Route-level React.lazy splitting for compact initial bundle
 * - Preserves TradingView Lightweight Charts Apache 2.0 footer attribution (Invariant #7)
 */
import React, { Suspense, lazy, useEffect } from "react";
import { useWorkbenchStore } from "../../stores/workbenchStore";
import { useTaskStore } from "../../stores/taskStore";
import { getInitialConfig } from "../../tauri/commands";
import { onThemeChange } from "../../theme";
import { ContextBar } from "./ContextBar";
import { ToastViewport } from "./ToastViewport";
import { CommandPalette } from "./CommandPalette";
import { TaskDrawer } from "../tasks/TaskDrawer";
import { DownloadWizard } from "../download/DownloadWizard";
import { AdvancedQueryPanel } from "../advanced/AdvancedQueryPanel";
import type { WorkbenchPage } from "../../types";

const MarketPage = lazy(() => import("../../pages/MarketPage").then((m) => ({ default: m.MarketPage })));
const DataPage = lazy(() => import("../../pages/DataPage").then((m) => ({ default: m.DataPage })));
const ResearchPage = lazy(() => import("../../pages/ResearchPage").then((m) => ({ default: m.ResearchPage })));
const RunsPage = lazy(() => import("../../pages/RunsPage").then((m) => ({ default: m.RunsPage })));
const SettingsPage = lazy(() => import("../../pages/SettingsPage").then((m) => ({ default: m.SettingsPage })));

const NAV_ITEMS: Array<{ id: WorkbenchPage; icon: string; label: string; keyHint: string }> = [
  { id: "market", icon: "📈", label: "行情", keyHint: "1" },
  { id: "data", icon: "🗂", label: "数据", keyHint: "2" },
  { id: "research", icon: "🔬", label: "研究", keyHint: "3" },
  { id: "runs", icon: "📊", label: "运行记录", keyHint: "4" },
  { id: "settings", icon: "⚙", label: "设置", keyHint: "5" },
];

export const AppShell: React.FC = () => {
  const {
    hydrated,
    cfg,
    page,
    dataRoot,
    workspaceRoot,
    online,
    trackedResearchJobIds,
    hydrateFromConfig,
    setPage,
    setCmdPaletteOpen,
    setShortcutHelpOpen,
  } = useWorkbenchStore();

  const initSubscription = useTaskStore((s) => s.initSubscription);
  const refreshExternal = useTaskStore((s) => s.refreshExternal);

  // Hydrate initial config + persisted UI state (T6)
  useEffect(() => {
    void getInitialConfig().then((c) => hydrateFromConfig(c));
    void initSubscription();
  }, [hydrateFromConfig, initSubscription]);

  // Keep resolved theme synced when OS system appearance toggles
  useEffect(() => {
    return onThemeChange((pref, resolved) => {
      useWorkbenchStore.setState({ themePref: pref, themeResolved: resolved });
    });
  }, []);

  // Initial external jobs sync once hydrated
  useEffect(() => {
    if (!hydrated || !cfg || !dataRoot) return;
    void refreshExternal({
      cfg,
      dataRoot,
      workspaceRoot,
      offline: !online,
      researchJobIds: trackedResearchJobIds,
    });
  }, [hydrated, cfg, dataRoot, workspaceRoot, online, trackedResearchJobIds, refreshExternal]);

  // Global keyboard shortcuts (⌘/Ctrl+K, ⌘/Ctrl+1..5, ?)
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      const mod = e.metaKey || e.ctrlKey;
      if (mod && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setCmdPaletteOpen(!useWorkbenchStore.getState().cmdPaletteOpen);
        return;
      }
      if (mod && ["1", "2", "3", "4", "5"].includes(e.key)) {
        e.preventDefault();
        const idx = Number(e.key) - 1;
        if (NAV_ITEMS[idx]) setPage(NAV_ITEMS[idx].id);
        return;
      }
      const tag = (e.target as HTMLElement | null)?.tagName;
      if (e.key === "?" && tag !== "INPUT" && tag !== "TEXTAREA" && tag !== "SELECT") {
        e.preventDefault();
        setShortcutHelpOpen(!useWorkbenchStore.getState().shortcutHelpOpen);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [setPage, setCmdPaletteOpen, setShortcutHelpOpen]);

  return (
    <div className="wb-shell" data-testid="wb-shell">
      <nav className="wb-sidebar" aria-label="主导航">
        <div className="wb-brand" title="Binance 研究工作台">Binance 研究工作台</div>
        {NAV_ITEMS.map((item) => (
          <button
            key={item.id}
            className="wb-nav-btn"
            aria-current={page === item.id ? "page" : undefined}
            data-testid={`nav-${item.id}`}
            title={`${item.label} (⌘${item.keyHint})`}
            onClick={() => setPage(item.id)}
          >
            <span aria-hidden="true">{item.icon}</span>
            <span className="wb-nav-label">{item.label}</span>
          </button>
        ))}
        <div style={{ flex: 1 }} />
        <button
          className="wb-nav-btn"
          onClick={() => setShortcutHelpOpen(true)}
          title="查看键盘快捷键 (?)"
        >
          <span aria-hidden="true">⌨</span>
          <span className="wb-nav-label">快捷键 (?)</span>
        </button>
      </nav>

      <ContextBar />

      <main className="wb-main">
        {!hydrated ? (
          <div className="card col">
            <div className="skeleton" style={{ width: "40%" }} />
            <div className="skeleton" style={{ height: 180 }} />
          </div>
        ) : (
          <Suspense fallback={<div className="card"><div className="skeleton" style={{ height: 120 }} /></div>}>
            {page === "market" && <MarketPage />}
            {page === "data" && <DataPage />}
            {page === "research" && <ResearchPage />}
            {page === "runs" && <RunsPage />}
            {page === "settings" && <SettingsPage />}
          </Suspense>
        )}
      </main>

      <footer className="wb-footer">
        <span>只读归档与因果回放 · 无合成行情</span>
        <span>Charts powered by TradingView Lightweight Charts (Apache-2.0)</span>
      </footer>

      <TaskDrawer />
      <DownloadWizard />
      <AdvancedQueryPanel />
      <CommandPalette />
      <ToastViewport />
    </div>
  );
};
