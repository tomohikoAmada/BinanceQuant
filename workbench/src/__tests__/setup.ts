import "@testing-library/jest-dom/vitest";

// Polyfill ResizeObserver & matchMedia for jsdom
if (typeof window !== "undefined") {
  if (!window.matchMedia) {
    window.matchMedia = (query: string) =>
      ({
        matches: false,
        media: query,
        onchange: null,
        addEventListener: () => {},
        removeEventListener: () => {},
        addListener: () => {},
        removeListener: () => {},
        dispatchEvent: () => false,
      }) as MediaQueryList;
  }
  if (!globalThis.ResizeObserver) {
    globalThis.ResizeObserver = class {
      observe() {}
      unobserve() {}
      disconnect() {}
    };
  }
  if (!window.localStorage || typeof window.localStorage.clear !== "function") {
    const store = new Map<string, string>();
    const storage: Storage = {
      get length() {
        return store.size;
      },
      clear: () => store.clear(),
      getItem: (k: string) => (store.has(k) ? store.get(k)! : null),
      key: (i: number) => Array.from(store.keys())[i] ?? null,
      removeItem: (k: string) => {
        store.delete(k);
      },
      setItem: (k: string, v: string) => {
        store.set(k, String(v));
      },
    };
    Object.defineProperty(window, "localStorage", { value: storage, configurable: true, writable: true });
    Object.defineProperty(globalThis, "localStorage", { value: storage, configurable: true, writable: true });
  }
  if (typeof HTMLCanvasElement !== "undefined") {
    const noop = () => {};
    const baseCtx: Record<string, unknown> = {
      canvas: null,
      getLineDash: () => [],
      measureText: (txt: string) => ({ width: (txt?.length ?? 0) * 7 }),
      createLinearGradient: () => ({ addColorStop: noop }),
      createRadialGradient: () => ({ addColorStop: noop }),
      createPattern: () => null,
      getImageData: () => ({ data: new Uint8ClampedArray(4) }),
      getTransform: () => ({ a: 1, b: 0, c: 0, d: 1, e: 0, f: 0 }),
    };
    const ctxProxy = new Proxy(baseCtx, {
      get(target, prop: string) {
        if (prop in target) return target[prop];
        return noop;
      },
    });
    Object.defineProperty(HTMLCanvasElement.prototype, "getContext", {
      value: () => ctxProxy,
      configurable: true,
      writable: true,
    });
  }
}
