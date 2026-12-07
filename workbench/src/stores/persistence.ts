/**
 * UI preference persistence via official `tauri-plugin-store` (WD4 / M-WB1 1.4 / T6).
 * Stores ONLY UI state (recent data directories <= 10, per-directory market/symbol/window,
 * layout split ratio, theme, last page) in `workbench-ui.json`, strictly separate from
 * toolchain config and never storing API keys.
 */
import { isTauriRuntime } from "../tauri/commands";
import type {
  PerDirectoryPreference,
  RecentDirectoryEntry,
  ThemePreference,
  WorkbenchPage,
} from "../types";

export interface PersistedUiState {
  version: number;
  lastDataRoot?: string;
  lastWorkspaceRoot?: string;
  lastPage?: WorkbenchPage;
  themePref?: ThemePreference;
  layoutSplitPct?: number;
  recentDataRoots: RecentDirectoryEntry[];
  perRootPrefs: Record<string, PerDirectoryPreference>;
  trackedResearchJobIds: string[];
}

const STORE_FILENAME = "workbench-ui.json";
const LOCAL_STORAGE_KEY = "bq-workbench-ui-store-v1";

export const DEFAULT_PERSISTED_STATE: PersistedUiState = {
  version: 1,
  recentDataRoots: [],
  perRootPrefs: {},
  trackedResearchJobIds: [],
};

export async function loadPersistedUiState(): Promise<PersistedUiState> {
  if (isTauriRuntime()) {
    try {
      const { load } = await import("@tauri-apps/plugin-store");
      const store = await load(STORE_FILENAME, { autoSave: false, defaults: {} });
      const saved = await store.get<PersistedUiState>("ui_state");
      if (saved && typeof saved === "object") {
        return { ...DEFAULT_PERSISTED_STATE, ...saved };
      }
    } catch {
      // Fall through to localStorage
    }
  }
  try {
    const raw = window.localStorage.getItem(LOCAL_STORAGE_KEY);
    if (raw) {
      const parsed = JSON.parse(raw) as Partial<PersistedUiState>;
      return { ...DEFAULT_PERSISTED_STATE, ...parsed };
    }
  } catch {
    // ignore
  }
  return { ...DEFAULT_PERSISTED_STATE };
}

export async function savePersistedUiState(state: PersistedUiState): Promise<void> {
  const capped: PersistedUiState = {
    ...state,
    recentDataRoots: state.recentDataRoots.slice(0, 10),
    trackedResearchJobIds: state.trackedResearchJobIds.slice(0, 30),
  };
  try {
    window.localStorage.setItem(LOCAL_STORAGE_KEY, JSON.stringify(capped));
  } catch {
    // ignore
  }
  if (isTauriRuntime()) {
    try {
      const { load } = await import("@tauri-apps/plugin-store");
      const store = await load(STORE_FILENAME, { autoSave: false, defaults: {} });
      await store.set("ui_state", capped);
      await store.save();
    } catch {
      // ignore in headless mock
    }
  }
}
