/**
 * ⌘K / Ctrl+K Command Palette & `?` Keyboard Shortcut Sheet (M-WB1 1.8 / C16).
 */
import React, { useMemo, useState } from "react";
import * as Dialog from "@radix-ui/react-dialog";
import { useWorkbenchStore } from "../../stores/workbenchStore";
import type { WorkbenchPage } from "../../types";

interface PaletteItem {
  id: string;
  group: string;
  label: string;
  hint?: string;
  run: () => void;
}

const KNOWN_SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "PEPEUSDT"];

export const CommandPalette: React.FC = () => {
  const {
    cmdPaletteOpen,
    shortcutHelpOpen,
    recentDataRoots,
    setCmdPaletteOpen,
    setShortcutHelpOpen,
    setPage,
    setMarketSymbol,
    setDataRoot,
    openDownloadWizard,
    setTaskDrawerOpen,
    setAdvancedQueryOpen,
    setTheme,
  } = useWorkbenchStore();

  const [query, setQuery] = useState("");

  const items = useMemo<PaletteItem[]>(() => {
    const pages: Array<{ id: WorkbenchPage; label: string; key: string }> = [
      { id: "market", label: "切换到 行情工作区", key: "⌘1" },
      { id: "data", label: "切换到 数据与覆盖", key: "⌘2" },
      { id: "research", label: "切换到 研究工作区", key: "⌘3" },
      { id: "runs", label: "切换到 运行记录与对比", key: "⌘4" },
      { id: "settings", label: "切换到 设置与诊断", key: "⌘5" },
    ];
    const list: PaletteItem[] = [
      ...pages.map((p) => ({
        id: `page-${p.id}`,
        group: "页面导航",
        label: p.label,
        hint: p.key,
        run: () => setPage(p.id),
      })),
      ...KNOWN_SYMBOLS.flatMap((sym) => [
        {
          id: `usdm-${sym}`,
          group: "切换标的",
          label: `USD-M 永续 · ${sym}`,
          run: () => {
            setMarketSymbol("USD_M", sym);
            setPage("market");
          },
        },
        {
          id: `spot-${sym}`,
          group: "切换标的",
          label: `现货 · ${sym}`,
          run: () => {
            setMarketSymbol("SPOT", sym);
            setPage("market");
          },
        },
      ]),
      ...recentDataRoots.map((r) => ({
        id: `dir-${r.path}`,
        group: "最近数据目录",
        label: `打开目录 ${r.label}`,
        hint: r.path,
        run: () => setDataRoot(r.path),
      })),
      {
        id: "act-download",
        group: "常用操作",
        label: "打开下载与智能补齐向导",
        run: () => openDownloadWizard(),
      },
      {
        id: "act-tasks",
        group: "常用操作",
        label: "打开右侧任务中心抽屉",
        run: () => setTaskDrawerOpen(true),
      },
      {
        id: "act-adv-query",
        group: "常用操作",
        label: "打开高级公开端点查询 (124 条)",
        run: () => setAdvancedQueryOpen(true),
      },
      { id: "theme-light", group: "外观", label: "切换为浅色外观", run: () => setTheme("light") },
      { id: "theme-dark", group: "外观", label: "切换为深色外观", run: () => setTheme("dark") },
      { id: "theme-sys", group: "外观", label: "外观跟随系统", run: () => setTheme("system") },
    ];
    return list;
  }, [recentDataRoots, setPage, setMarketSymbol, setDataRoot, openDownloadWizard, setTaskDrawerOpen, setAdvancedQueryOpen, setTheme]);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return items.slice(0, 14);
    return items.filter((i) => i.label.toLowerCase().includes(q) || (i.hint ?? "").toLowerCase().includes(q)).slice(0, 20);
  }, [items, query]);

  return (
    <>
      <Dialog.Root open={cmdPaletteOpen} onOpenChange={(v) => { setCmdPaletteOpen(v); if (!v) setQuery(""); }}>
        <Dialog.Portal>
          <Dialog.Overlay className="dialog-overlay">
            <Dialog.Content className="dialog-content" style={{ maxWidth: 560 }} data-testid="command-palette">
              <Dialog.Title style={{ margin: 0, fontSize: 15 }}>快速命令面板</Dialog.Title>
              <input
                autoFocus
                data-testid="command-palette-input"
                placeholder="输入标的（如 ETHUSDT）、页面名称、最近目录或操作…"
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter" && filtered[0]) {
                    filtered[0].run();
                    setCmdPaletteOpen(false);
                    setQuery("");
                  }
                }}
                style={{ width: "100%", padding: "8px 10px", fontSize: 13 }}
              />
              <div style={{ maxHeight: 340, overflowY: "auto", display: "flex", flexDirection: "column", gap: 4 }}>
                {filtered.map((item) => (
                  <button
                    key={item.id}
                    style={{ display: "flex", justifyContent: "space-between", textAlign: "left", padding: "7px 10px" }}
                    onClick={() => {
                      item.run();
                      setCmdPaletteOpen(false);
                      setQuery("");
                    }}
                  >
                    <span>
                      <span className="tag neutral" style={{ marginRight: 6 }}>{item.group}</span>
                      {item.label}
                    </span>
                    {item.hint && <span className="sub mono">{item.hint}</span>}
                  </button>
                ))}
                {filtered.length === 0 && <div className="sub">没有匹配的命令或标的</div>}
              </div>
            </Dialog.Content>
          </Dialog.Overlay>
        </Dialog.Portal>
      </Dialog.Root>

      <Dialog.Root open={shortcutHelpOpen} onOpenChange={setShortcutHelpOpen}>
        <Dialog.Portal>
          <Dialog.Overlay className="dialog-overlay">
            <Dialog.Content className="dialog-content" style={{ maxWidth: 480 }} data-testid="shortcut-help">
              <Dialog.Title style={{ margin: 0, fontSize: 15 }}>键盘快捷键速查</Dialog.Title>
              <table className="wb-table">
                <thead>
                  <tr><th>快捷键</th><th>操作</th></tr>
                </thead>
                <tbody>
                  <tr><td className="mono">⌘ / Ctrl + K</td><td>打开快速命令面板</td></tr>
                  <tr><td className="mono">⌘ / Ctrl + 1…5</td><td>切换 行情 / 数据 / 研究 / 运行记录 / 设置</td></tr>
                  <tr><td className="mono">?</td><td>打开 / 关闭本快捷键速查</td></tr>
                  <tr><td className="mono">Space</td><td>回放模式：播放 / 暂停</td></tr>
                  <tr><td className="mono">← / →</td><td>回放模式：上一步 / 下一步</td></tr>
                  <tr><td className="mono">Shift + ← / →</td><td>回放模式：快退 / 快进 10 步</td></tr>
                  <tr><td className="mono">Home / End</td><td>回放模式：跳到起点 / 终点</td></tr>
                  <tr><td className="mono">G</td><td>回放模式：跳到下一数据缺口</td></tr>
                  <tr><td className="mono">[ / ]</td><td>回放模式：减速 / 加速</td></tr>
                </tbody>
              </table>
              <div className="row" style={{ justifyContent: "flex-end" }}>
                <button className="primary" onClick={() => setShortcutHelpOpen(false)}>关闭</button>
              </div>
            </Dialog.Content>
          </Dialog.Overlay>
        </Dialog.Portal>
      </Dialog.Root>
    </>
  );
};
