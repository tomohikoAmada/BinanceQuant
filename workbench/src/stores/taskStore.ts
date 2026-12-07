/**
 * Monotonic task store fed by Rust Tauri Channel push + Rust-side external job poller (M-WB3 3.4/3.5 / WD5).
 * Merges per `task.id` only when incoming `sequence >= existing.sequence` so UI rows update in place
 * without flickering or losing button clicks.
 */
import { create } from "zustand";
import type { BackgroundTaskSnapshot } from "../types";
import { pollExternalJobsOnce, subscribeTasksChannel } from "../tauri/commands";
import type { WorkbenchConfig } from "../types";

export interface TaskStoreState {
  tasksById: Record<string, BackgroundTaskSnapshot>;
  recorderJobs: Array<Record<string, unknown>>;
  researchJobs: Array<Record<string, unknown>>;
  subscribed: boolean;
  mergeTask: (snap: BackgroundTaskSnapshot) => void;
  mergeTasks: (snaps: BackgroundTaskSnapshot[]) => void;
  setExternalJobs: (rec: Array<Record<string, unknown>>, res: Array<Record<string, unknown>>) => void;
  initSubscription: () => Promise<void>;
  refreshExternal: (params: {
    cfg: WorkbenchConfig;
    dataRoot: string;
    workspaceRoot: string;
    offline: boolean;
    researchJobIds: string[];
  }) => Promise<void>;
}

export const useTaskStore = create<TaskStoreState>((set, get) => ({
  tasksById: {},
  recorderJobs: [],
  researchJobs: [],
  subscribed: false,

  mergeTask: (snap) =>
    set((s) => {
      const prev = s.tasksById[snap.id];
      if (prev && snap.sequence < prev.sequence) return s;
      return { tasksById: { ...s.tasksById, [snap.id]: snap } };
    }),

  mergeTasks: (snaps) =>
    set((s) => {
      let changed = false;
      const next = { ...s.tasksById };
      for (const snap of snaps) {
        const prev = next[snap.id];
        if (!prev || snap.sequence >= prev.sequence) {
          next[snap.id] = snap;
          changed = true;
        }
      }
      return changed ? { tasksById: next } : s;
    }),

  setExternalJobs: (recorderJobs, researchJobs) => set({ recorderJobs, researchJobs }),

  initSubscription: async () => {
    if (get().subscribed) return;
    set({ subscribed: true });
    try {
      const initial = await subscribeTasksChannel((snap) => {
        get().mergeTask(snap);
      });
      get().mergeTasks(initial);
    } catch {
      // ignore in headless test
    }
  },

  refreshExternal: async ({ cfg, dataRoot, workspaceRoot, offline, researchJobIds }) => {
    try {
      const res = await pollExternalJobsOnce({
        recorderBin: cfg.default_recorder_bin,
        dataRoot,
        offline,
        pythonBin: cfg.default_python_bin,
        researchScript: cfg.default_research_script,
        workspaceRoot,
        researchJobIds,
      });
      get().mergeTasks(res.tasks ?? []);
      set({
        recorderJobs: res.recorder_jobs ?? [],
        researchJobs: res.research_jobs ?? [],
      });
    } catch {
      // non-fatal when recorder binary unavailable
    }
  },
}));
