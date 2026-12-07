import type { ResolvedTheme, ThemePreference } from "./types";

const THEME_STORAGE_KEY = "bq-workbench-theme";

type ThemeListener = (pref: ThemePreference, resolved: ResolvedTheme) => void;

const listeners = new Set<ThemeListener>();
let currentPref: ThemePreference = "system";
let currentResolved: ResolvedTheme = "light";
let initialized = false;

function detectSystemTheme(): ResolvedTheme {
  if (typeof window !== "undefined" && window.matchMedia) {
    return window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
  }
  return "light";
}

function resolveTheme(pref: ThemePreference, overrideSystem?: ResolvedTheme): ResolvedTheme {
  if (pref === "light") return "light";
  if (pref === "dark") return "dark";
  return overrideSystem ?? detectSystemTheme();
}

function syncNativeWindowTheme(pref: ThemePreference): void {
  if (typeof window === "undefined") return;
  if (!(window as unknown as { __TAURI_INTERNALS__?: unknown }).__TAURI_INTERNALS__) return;
  void import("@tauri-apps/api/window")
    .then(async ({ getCurrentWindow }) => {
      const win = getCurrentWindow();
      await win.setTheme(pref === "system" ? null : pref);
    })
    .catch(() => {
      // Optional in headless / browser preview
    });
}

function applyDomTheme(pref: ThemePreference, resolved: ResolvedTheme): void {
  if (typeof document === "undefined") return;
  document.documentElement.dataset.theme = resolved;
  document.documentElement.dataset.themePref = pref;
  document.documentElement.style.colorScheme = resolved;
  syncNativeWindowTheme(pref);
}

function notify(): void {
  for (const fn of listeners) {
    try {
      fn(currentPref, currentResolved);
    } catch {
      // ignore listener error
    }
  }
}

export function initThemeManager(): { pref: ThemePreference; resolved: ResolvedTheme } {
  if (!initialized) {
    initialized = true;
    try {
      const saved = window.localStorage.getItem(THEME_STORAGE_KEY);
      if (saved === "system" || saved === "light" || saved === "dark") {
        currentPref = saved;
      }
    } catch {
      currentPref = "system";
    }
    currentResolved = resolveTheme(currentPref);
    applyDomTheme(currentPref, currentResolved);

    if (typeof window !== "undefined" && window.matchMedia) {
      const mq = window.matchMedia("(prefers-color-scheme: dark)");
      const onChange = (ev: MediaQueryListEvent) => {
        if (currentPref === "system") {
          currentResolved = ev.matches ? "dark" : "light";
          applyDomTheme(currentPref, currentResolved);
          notify();
        }
      };
      if (typeof mq.addEventListener === "function") {
        mq.addEventListener("change", onChange);
      } else if (typeof mq.addListener === "function") {
        mq.addListener(onChange);
      }
    }

    // Also subscribe to Tauri native window theme events when packaged on macOS/Windows
    if (typeof window !== "undefined" && (window as unknown as { __TAURI_INTERNALS__?: unknown }).__TAURI_INTERNALS__) {
      void import("@tauri-apps/api/window")
        .then(async ({ getCurrentWindow }) => {
          const win = getCurrentWindow();
          await win.onThemeChanged(({ payload }) => {
            if (currentPref === "system") {
              currentResolved = payload === "dark" ? "dark" : "light";
              applyDomTheme(currentPref, currentResolved);
              notify();
            }
          });
        })
        .catch(() => {
          // Optional when running in browser preview
        });
    }
  }
  return { pref: currentPref, resolved: currentResolved };
}

export function setThemePreference(pref: ThemePreference): ResolvedTheme {
  currentPref = pref;
  try {
    window.localStorage.setItem(THEME_STORAGE_KEY, pref);
  } catch {
    // ignore storage failures
  }
  currentResolved = resolveTheme(pref);
  applyDomTheme(currentPref, currentResolved);
  notify();
  return currentResolved;
}

export function getThemeState(): { pref: ThemePreference; resolved: ResolvedTheme } {
  if (!initialized) initThemeManager();
  return { pref: currentPref, resolved: currentResolved };
}

export function onThemeChange(listener: ThemeListener): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

export function getChartPalette(theme: ResolvedTheme) {
  if (theme === "dark") {
    return {
      bg: "#151f26",
      surface: "#1a272e",
      fg: "#e2e9eb",
      sub: "#a3b6bd",
      grid: "#28363f",
      border: "#34454d",
      accent: "#67d6c0",
      up: "#68d5b4",
      down: "#f78e89",
      amber: "#f1bf73",
      vwap: "#7ec8f8",
      compare: "#f1bf73",
    };
  }
  return {
    bg: "#ffffff",
    surface: "#f6f8fa",
    fg: "#172d3b",
    sub: "#4f6573",
    grid: "#e7ebee",
    border: "#d5dfe4",
    accent: "#006d63",
    up: "#087761",
    down: "#ae3c42",
    amber: "#965300",
    vwap: "#1a6fb0",
    compare: "#965300",
  };
}
