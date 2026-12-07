/**
 * Single-source global WorkbenchContext store (M-WB1 1.2 / T6).
 * Every context mutation atomically bumps `cursorVersion` so stale async responses are dropped.
 */
import { create } from "zustand";
import type {
  ClockMode,
  KlineIntervalSecs,
  MarketMode,
  PerDirectoryPreference,
  RecentDirectoryEntry,
  ResolvedTheme,
  ThemePreference,
  TimezoneMode,
  WindowPreset,
  WorkbenchConfig,
  WorkbenchPage,
} from "../types";
import { initThemeManager, setThemePreference } from "../theme";
import { loadPersistedUiState, savePersistedUiState, type PersistedUiState } from "./persistence";

export interface FreezeDraftWindow {
  market: string;
  symbol: string;
  startNs: string | null;
  endNs: string | null;
  clock: ClockMode;
  revisionId: string | null;
}

export interface WorkbenchStoreState {
  hydrated: boolean;
  cfg: WorkbenchConfig | null;
  page: WorkbenchPage;
  dataRoot: string;
  revisionId: string | null;
  workspaceRoot: string;
  market: string;
  symbol: string;
  windowPreset: WindowPreset;
  windowStartNs: string | null;
  windowEndNs: string | null;
  intervalSecs: KlineIntervalSecs;
  clock: ClockMode;
  timezone: TimezoneMode;
  online: boolean;
  marketMode: MarketMode;
  replayCursorNs: string | null;
  replayStepIndex: number;
  cursorVersion: number;
  layoutSplitPct: number;
  themePref: ThemePreference;
  themeResolved: ResolvedTheme;
  recentDataRoots: RecentDirectoryEntry[];
  perRootPrefs: Record<string, PerDirectoryPreference>;
  trackedResearchJobIds: string[];
  taskDrawerOpen: boolean;
  downloadWizardOpen: boolean;
  downloadPrefill: { market?: string; symbol?: string; streams?: string[]; startNs?: string | null; endNs?: string | null } | null;
  advancedQueryOpen: boolean;
  cmdPaletteOpen: boolean;
  shortcutHelpOpen: boolean;
  freezeDraft: FreezeDraftWindow | null;
  compareRunIds: string[];
  missingSavedDirWarning: string | null;

  hydrateFromConfig: (cfg: WorkbenchConfig) => Promise<void>;
  setPage: (page: WorkbenchPage) => void;
  setDataRoot: (path: string, revisionId?: string | null) => void;
  setRevisionId: (rev: string | null) => void;
  setWorkspaceRoot: (path: string) => void;
  setMarketSymbol: (market: string, symbol: string) => void;
  setWindow: (preset: WindowPreset, startNs?: string | null, endNs?: string | null) => void;
  setIntervalSecs: (secs: KlineIntervalSecs) => void;
  setClock: (clock: ClockMode) => void;
  setTimezone: (tz: TimezoneMode) => void;
  setOnline: (online: boolean) => void;
  setMarketMode: (mode: MarketMode) => void;
  setReplayCursor: (stepIndex: number, cursorNs: string | null) => void;
  setLayoutSplitPct: (pct: number) => void;
  setTheme: (pref: ThemePreference) => void;
  setTaskDrawerOpen: (open: boolean) => void;
  openDownloadWizard: (prefill?: WorkbenchStoreState["downloadPrefill"]) => void;
  closeDownloadWizard: () => void;
  setAdvancedQueryOpen: (open: boolean) => void;
  setCmdPaletteOpen: (open: boolean) => void;
  setShortcutHelpOpen: (open: boolean) => void;
  openFreezeFromMarket: (draft: FreezeDraftWindow) => void;
  clearFreezeDraft: () => void;
  trackResearchJob: (jobId: string) => void;
  toggleCompareRunId: (runId: string) => void;
  drillToMarketAt: (market: string, symbol: string, tsNs: string) => void;
  setMissingSavedDirWarning: (msg: string | null) => void;
}

function baseLabel(p: string): string {
  const parts = p.replace(/\\/g, "/").split("/").filter(Boolean);
  return parts[parts.length - 1] || p || "默认目录";
}

function persistSnapshot(s: WorkbenchStoreState): void {
  const perRoot: Record<string, PerDirectoryPreference> = {
    ...s.perRootPrefs,
    ...(s.dataRoot
      ? {
          [s.dataRoot]: {
            market: s.market,
            symbol: s.symbol,
            windowPreset: s.windowPreset,
            windowStartNs: s.windowStartNs,
            windowEndNs: s.windowEndNs,
            intervalSecs: s.intervalSecs,
          },
        }
      : {}),
  };
  const doc: PersistedUiState = {
    version: 1,
    lastDataRoot: s.dataRoot,
    lastWorkspaceRoot: s.workspaceRoot,
    lastPage: s.page,
    themePref: s.themePref,
    layoutSplitPct: s.layoutSplitPct,
    recentDataRoots: s.recentDataRoots,
    perRootPrefs: perRoot,
    trackedResearchJobIds: s.trackedResearchJobIds,
  };
  void savePersistedUiState(doc);
}

const initialTheme = typeof window !== "undefined" ? initThemeManager() : { pref: "system" as ThemePreference, resolved: "light" as ResolvedTheme };

export const useWorkbenchStore = create<WorkbenchStoreState>((set, get) => ({
  hydrated: false,
  cfg: null,
  page: "market",
  dataRoot: "",
  revisionId: null,
  workspaceRoot: "",
  market: "USD_M",
  symbol: "BTCUSDT",
  windowPreset: "1h",
  windowStartNs: null,
  windowEndNs: null,
  intervalSecs: 60,
  clock: "strategy_visible",
  timezone: "UTC",
  online: false, // Offline by default (Invariant #4)
  marketMode: "browse",
  replayCursorNs: null,
  replayStepIndex: 0,
  cursorVersion: 1,
  layoutSplitPct: 60,
  themePref: initialTheme.pref,
  themeResolved: initialTheme.resolved,
  recentDataRoots: [],
  perRootPrefs: {},
  trackedResearchJobIds: [],
  taskDrawerOpen: false,
  downloadWizardOpen: false,
  downloadPrefill: null,
  advancedQueryOpen: false,
  cmdPaletteOpen: false,
  shortcutHelpOpen: false,
  freezeDraft: null,
  compareRunIds: [],
  missingSavedDirWarning: null,

  hydrateFromConfig: async (cfg) => {
    const saved = await loadPersistedUiState();
    const chosenRoot = saved.lastDataRoot || cfg.default_data_root;
    const perRoot = saved.perRootPrefs[chosenRoot];
    const recent = saved.recentDataRoots.length
      ? saved.recentDataRoots
      : chosenRoot
        ? [{ path: chosenRoot, label: baseLabel(chosenRoot), lastOpenedAt: Date.now() }]
        : [];
    const themePref = saved.themePref ?? get().themePref;
    const themeResolved = setThemePreference(themePref);
    set({
      hydrated: true,
      cfg,
      dataRoot: chosenRoot,
      workspaceRoot: saved.lastWorkspaceRoot || cfg.default_workspace_root,
      page: saved.lastPage || "market",
      market: perRoot?.market || "USD_M",
      symbol: perRoot?.symbol || "BTCUSDT",
      windowPreset: perRoot?.windowPreset || "1h",
      windowStartNs: perRoot?.windowStartNs ?? null,
      windowEndNs: perRoot?.windowEndNs ?? null,
      intervalSecs: perRoot?.intervalSecs || 60,
      layoutSplitPct: saved.layoutSplitPct ?? 60,
      recentDataRoots: recent,
      perRootPrefs: saved.perRootPrefs,
      trackedResearchJobIds: saved.trackedResearchJobIds ?? [],
      themePref,
      themeResolved,
    });
  },

  setPage: (page) => {
    set({ page });
    persistSnapshot(get());
  },

  setDataRoot: (path, revisionId = null) => {
    const clean = path.trim();
    if (!clean) return;
    const cur = get();
    const filtered = cur.recentDataRoots.filter((r) => r.path !== clean);
    const recentDataRoots = [{ path: clean, label: baseLabel(clean), lastOpenedAt: Date.now() }, ...filtered].slice(0, 10);
    const savedPref = cur.perRootPrefs[clean];
    set({
      dataRoot: clean,
      revisionId,
      recentDataRoots,
      market: savedPref?.market ?? cur.market,
      symbol: savedPref?.symbol ?? cur.symbol,
      windowPreset: savedPref?.windowPreset ?? cur.windowPreset,
      windowStartNs: savedPref?.windowStartNs ?? null,
      windowEndNs: savedPref?.windowEndNs ?? null,
      intervalSecs: savedPref?.intervalSecs ?? cur.intervalSecs,
      replayCursorNs: null,
      replayStepIndex: 0,
      cursorVersion: cur.cursorVersion + 1,
      missingSavedDirWarning: null,
    });
    persistSnapshot(get());
  },

  setRevisionId: (revisionId) => set((s) => ({ revisionId, cursorVersion: s.cursorVersion + 1 })),

  setWorkspaceRoot: (path) => {
    const clean = path.trim();
    if (!clean) return;
    set((s) => ({ workspaceRoot: clean, cursorVersion: s.cursorVersion + 1 }));
    persistSnapshot(get());
  },

  setMarketSymbol: (market, symbol) => {
    set((s) => ({
      market,
      symbol: symbol.trim().toUpperCase(),
      replayCursorNs: null,
      replayStepIndex: 0,
      cursorVersion: s.cursorVersion + 1,
    }));
    persistSnapshot(get());
  },

  setWindow: (windowPreset, windowStartNs = null, windowEndNs = null) => {
    set((s) => ({
      windowPreset,
      windowStartNs,
      windowEndNs,
      replayCursorNs: null,
      replayStepIndex: 0,
      cursorVersion: s.cursorVersion + 1,
    }));
    persistSnapshot(get());
  },

  setIntervalSecs: (intervalSecs) => {
    set((s) => ({ intervalSecs, cursorVersion: s.cursorVersion + 1 }));
    persistSnapshot(get());
  },

  setClock: (clock) => set((s) => ({ clock, cursorVersion: s.cursorVersion + 1 })),
  setTimezone: (timezone) => set({ timezone }),
  setOnline: (online) => set({ online }),
  setMarketMode: (marketMode) => set((s) => ({ marketMode, cursorVersion: s.cursorVersion + 1 })),
  setReplayCursor: (replayStepIndex, replayCursorNs) =>
    set((s) => ({ replayStepIndex, replayCursorNs, cursorVersion: s.cursorVersion + 1 })),

  setLayoutSplitPct: (pct) => {
    const clamped = Math.max(35, Math.min(78, Math.round(pct)));
    set({ layoutSplitPct: clamped });
    persistSnapshot(get());
  },

  setTheme: (pref) => {
    const resolved = setThemePreference(pref);
    set({ themePref: pref, themeResolved: resolved });
    persistSnapshot(get());
  },

  setTaskDrawerOpen: (taskDrawerOpen) => set({ taskDrawerOpen }),
  openDownloadWizard: (downloadPrefill = null) => set({ downloadWizardOpen: true, downloadPrefill }),
  closeDownloadWizard: () => set({ downloadWizardOpen: false, downloadPrefill: null }),
  setAdvancedQueryOpen: (advancedQueryOpen) => set({ advancedQueryOpen }),
  setCmdPaletteOpen: (cmdPaletteOpen) => set({ cmdPaletteOpen }),
  setShortcutHelpOpen: (shortcutHelpOpen) => set({ shortcutHelpOpen }),

  openFreezeFromMarket: (freezeDraft) => set({ freezeDraft, page: "research" }),
  clearFreezeDraft: () => set({ freezeDraft: null }),

  trackResearchJob: (jobId) => {
    const clean = jobId.trim();
    if (!clean) return;
    set((s) => ({
      trackedResearchJobIds: [clean, ...s.trackedResearchJobIds.filter((x) => x !== clean)].slice(0, 30),
    }));
    persistSnapshot(get());
  },

  toggleCompareRunId: (runId) =>
    set((s) => ({
      compareRunIds: s.compareRunIds.includes(runId)
        ? s.compareRunIds.filter((id) => id !== runId)
        : [...s.compareRunIds, runId],
    })),

  drillToMarketAt: (market, symbol, tsNs) => {
    const normMkt = market.toLowerCase().includes("spot") ? "SPOT" : "USD_M";
    set((s) => ({
      page: "market",
      market: normMkt,
      symbol: symbol.toUpperCase(),
      marketMode: "replay",
      replayCursorNs: tsNs,
      cursorVersion: s.cursorVersion + 1,
    }));
  },

  setMissingSavedDirWarning: (missingSavedDirWarning) => set({ missingSavedDirWarning }),
}));
