/**
 * Unified Toast & expandable UiError store (M-WB1 1.6 / C6).
 * Success toasts auto-dismiss in 3s (`role="status"`).
 * Failures render as expandable error cards (`role="alert"`) with copy + remediation actions.
 */
import { create } from "zustand";
import type { UiError } from "../types";

export interface ToastItem {
  id: string;
  kind: "success" | "info" | "error";
  summary: string;
  error?: UiError;
  createdAt: number;
}

interface ToastStoreState {
  items: ToastItem[];
  pushSuccess: (summary: string) => void;
  pushInfo: (summary: string) => void;
  pushError: (err: UiError) => void;
  dismiss: (id: string) => void;
  clearAll: () => void;
}

let seq = 0;

export const useToastStore = create<ToastStoreState>((set, get) => ({
  items: [],
  pushSuccess: (summary) => {
    const id = `toast-${Date.now()}-${++seq}`;
    set((s) => ({ items: [...s.items.slice(-4), { id, kind: "success", summary, createdAt: Date.now() }] }));
    setTimeout(() => get().dismiss(id), 3000);
  },
  pushInfo: (summary) => {
    const id = `toast-${Date.now()}-${++seq}`;
    set((s) => ({ items: [...s.items.slice(-4), { id, kind: "info", summary, createdAt: Date.now() }] }));
    setTimeout(() => get().dismiss(id), 4000);
  },
  pushError: (error) => {
    const id = `toast-${Date.now()}-${++seq}`;
    set((s) => ({ items: [...s.items.slice(-4), { id, kind: "error", summary: error.summary, error, createdAt: Date.now() }] }));
  },
  dismiss: (id) => set((s) => ({ items: s.items.filter((i) => i.id !== id) })),
  clearAll: () => set({ items: [] }),
}));
