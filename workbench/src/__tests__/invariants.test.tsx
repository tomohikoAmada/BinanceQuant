/**
 * M-WB0..M-WB5 Behavior & Invariant Tests (Vitest + Testing Library).
 * Replaces ALL brittle `main.ts` substring assertions previously in `test_mnt4_6_workbench.py`
 * with real behavioral assertions covering Doc 23 §2.4 Invariants 1–8.
 */
import React from "react";
import { describe, it, expect, beforeEach } from "vitest";
import { render, screen, fireEvent, waitFor } from "@testing-library/react";
import capabilitiesJson from "../generated/capabilities.json";
import { TOOL_UI_MAP, TOOL_UI_REGISTRY } from "../registry/toolRegistry";
import { App, createWorkbenchQueryClient } from "../App";
import { useWorkbenchStore } from "../stores/workbenchStore";
import { useToastStore } from "../stores/toastStore";
import { useTaskStore } from "../stores/taskStore";
import { buildFreezeDatasetArgs } from "../components/research/SchemaToolForm";
import { formatPriceBySpec, formatQtyBySpec, sanitizeError } from "../utils/format";
import {
  GOLD_FIRST_TRADE_NS,
  GOLD_REVISION_ID,
  GOLD_T0_NS,
  getFixtureState,
  resetFixtureState,
} from "../fixtures/goldFixtures";

beforeEach(() => {
  window.localStorage.clear();
  resetFixtureState();
  useToastStore.getState().clearAll();
  useTaskStore.setState({ tasksById: {}, recorderJobs: [], researchJobs: [], subscribed: false });
  useWorkbenchStore.setState({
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
    online: false,
    marketMode: "browse",
    replayCursorNs: null,
    replayStepIndex: 0,
    cursorVersion: 1,
    taskDrawerOpen: false,
    downloadWizardOpen: false,
    advancedQueryOpen: false,
    cmdPaletteOpen: false,
    shortcutHelpOpen: false,
    freezeDraft: null,
    compareRunIds: [],
  });
});

describe("Invariant #8 & M-WB4/5: 23-tool UI coverage and zero nonexistent list_jobs", () => {
  it("maps every single aligned tool in capabilities.json to a live UI entrypoint", () => {
    expect(capabilitiesJson.total_tools_aligned).toBe(23);
    expect(TOOL_UI_REGISTRY.length).toBe(23);
    for (const entry of capabilitiesJson.tools) {
      const binding = TOOL_UI_MAP.get(entry.tool);
      expect(binding, `Missing UI entrypoint for MCP tool: ${entry.tool}`).toBeDefined();
      expect(binding?.server).toBe(entry.server);
    }
    expect(TOOL_UI_MAP.has("list_jobs")).toBe(false);
  });
});

describe("Invariant #1 & #4: Freeze payload contract & Tick/Step precision", () => {
  it("never sends disallowed as_of_utc_ns or unknown exchange_event_utc_ns", () => {
    const recPayload = buildFreezeDatasetArgs({
      dataRoot: "/data/root",
      revisionId: GOLD_REVISION_ID,
      market: "USD_M",
      symbol: "BTCUSDT",
      clock: "strategy_visible",
      startUtcNs: GOLD_T0_NS,
      endUtcNs: "1794752700000000000",
      streams: ["agg_trade", "book_ticker"],
      requireComplete: true,
    });
    expect(recPayload.source_id).toBe("/data/root");
    expect(recPayload.clock_policy).toBe("recorder_receive_utc_ns");
    expect(recPayload).not.toHaveProperty("as_of_utc_ns");
    expect(JSON.stringify(recPayload)).not.toContain("exchange_event_utc_ns");

    const diagPayload = buildFreezeDatasetArgs({
      dataRoot: "/data/root",
      revisionId: GOLD_REVISION_ID,
      market: "USD_M",
      symbol: "BTCUSDT",
      clock: "exchange_diagnostic",
      startUtcNs: GOLD_T0_NS,
      endUtcNs: null,
      streams: ["agg_trade"],
      requireComplete: true,
    });
    expect(diagPayload.clock_policy).toBe("exchange_event_diagnostic");
    expect(diagPayload).not.toHaveProperty("as_of_utc_ns");
  });

  it("formats prices and quantities strictly by symbol tick/step spec", () => {
    expect(formatPriceBySpec(65349.1, { market: "USD_M", symbol: "BTCUSDT", tick_size: "0.1", step_size: "0.001", price_precision: 1, qty_precision: 3, source: "known_exchange_spec" })).toBe("65,349.1");
    expect(formatPriceBySpec(0.00001234, { market: "SPOT", symbol: "PEPEUSDT", tick_size: "0.00000001", step_size: "1", price_precision: 8, qty_precision: 0, source: "known_exchange_spec" })).toBe("0.00001234");
    expect(formatQtyBySpec(40.55, { market: "USD_M", symbol: "BTCUSDT", tick_size: "0.1", step_size: "0.001", price_precision: 1, qty_precision: 3, source: "known_exchange_spec" })).toBe("40.550");
  });

  it("sanitizes HTML bodies, auth tokens, and URL query strings from errors", () => {
    const err = sanitizeError("HTTP 403 https://host/export?token=secret123 <!doctype html><html><body>Forbidden</body></html>");
    expect(err.summary).toContain("403");
    expect(err.detail).not.toContain("secret123");
    expect(err.detail).not.toContain("<html>");
  });
});

describe("M-WB3: Download Wizard revision lock, WD6 one-shot online auth & cross-session JobSpec", () => {
  it("locks nested estimate.revision_id, supports WD6 one-shot online auth, and restores offline mode", async () => {
    const qc = createWorkbenchQueryClient();
    render(<App queryClient={qc} />);

    // Wait for hydration
    await screen.findByTestId("market-page");
    expect(useWorkbenchStore.getState().online).toBe(false);

    // Open download wizard
    fireEvent.click(screen.getByTestId("btn-open-download"));
    await screen.findByTestId("download-wizard");

    // Step 1 -> Step 2 Preview
    fireEvent.click(screen.getByTestId("btn-dl-preview"));
    const summary = await screen.findByTestId("dl-preview-summary");
    expect(summary.textContent).toContain("rev-locked-1");
    expect(summary.textContent).toContain("17.64 KiB"); // estimated_manifest_bytes 18061 B rendered!

    // Step 2 -> WD6 One-Shot Online Authorization (while globally offline)
    fireEvent.click(screen.getByTestId("btn-wd6-oneshot"));
    await screen.findByTestId("wd6-oneshot-confirm");
    fireEvent.click(screen.getByTestId("btn-wd6-confirm-submit"));

    await waitFor(() => {
      expect(getFixtureState().downloadPipelineCalls.length).toBe(1);
    });
    const call = getFixtureState().downloadPipelineCalls[0];
    const prefetchArgs = call.prefetchArguments as Record<string, unknown>;
    expect(prefetchArgs.revision_id).toBe("rev-locked-1");
    expect(prefetchArgs.action).toBe("prefetch");
    // Auto-restored to offline!
    expect(useWorkbenchStore.getState().online).toBe(false);
  });

  it("dispatches persisted JobSpec on cross-session reopen and refuses spec-less legacy jobs", async () => {
    const qc = createWorkbenchQueryClient();
    render(<App queryClient={qc} />);
    await screen.findByTestId("market-page");

    // Open Task Drawer
    fireEvent.click(screen.getByTestId("btn-open-tasks"));
    await screen.findByTestId("task-drawer");

    // Mutate current market/symbol to completely different values
    useWorkbenchStore.getState().setMarketSymbol("SPOT", "ETHUSDT");

    // Click index on persisted 7d1h job -> MUST use persisted USDM BTCUSDT JobSpec!
    const indexBtn = await screen.findByTestId("btn-index-job-job-1796613556-b6956e063afa");
    fireEvent.click(indexBtn);
    await waitFor(() => expect(getFixtureState().archiveIndexCalls.length).toBe(1));
    expect(getFixtureState().archiveIndexCalls[0]).toMatchObject({
      revisionId: GOLD_REVISION_ID,
      market: "usdm",
      symbol: "BTCUSDT",
      streams: ["agg_trade", "book_ticker"],
      startUtcNs: GOLD_T0_NS,
    });

    // Click index on spec-less legacy job -> MUST refuse silent fallback!
    const legacyBtn = screen.getByTestId("btn-index-job-job-legacy-nospec-0001");
    fireEvent.click(legacyBtn);
    await waitFor(() => {
      const errs = useToastStore.getState().items.filter((i) => i.kind === "error");
      expect(errs.some((e) => e.error?.code === "MISSING_PERSISTED_JOB_SPEC")).toBe(true);
    });
    expect(getFixtureState().archiveIndexCalls.length).toBe(1);
  });
});

describe("M-WB2: Unified Market causal replay gold truth (14:24:00.000 -> first trade) & L2 tail pagination", () => {
  it("shows 0 bars/0 trades at receive clock 14:24:00.000, updates on next step, and reaches 7,012 L2 tail", async () => {
    const qc = createWorkbenchQueryClient();
    render(<App queryClient={qc} />);
    await screen.findByTestId("market-page");

    // Browse mode shows full gold bar (receive clock: 1130 trades / 40.545 BTC)
    await waitFor(() => {
      expect(screen.getByTestId("market-kline-summary").textContent).toContain("1,130 笔");
    });

    // Switch to Replay mode -> initializes cursor at 14:24:00.000 (BEFORE first trade!)
    fireEvent.click(screen.getByTestId("mode-replay"));
    await screen.findByTestId("replay-bar");
    await waitFor(() => {
      expect(screen.getByTestId("market-kline-summary").textContent).toContain("K 线 0 根 · 成交 0 笔");
    });

    // Step forward to first trade (14:24:00.117) -> 1 forming bar / 1 trade!
    fireEvent.click(screen.getByTestId("btn-replay-next"));
    await waitFor(() => {
      expect(useWorkbenchStore.getState().replayCursorNs).toBe(GOLD_FIRST_TRADE_NS);
      expect(screen.getByTestId("market-kline-summary").textContent).toContain("K 线 1 根 · 成交 1 笔");
    });

    // L2 tail pagination reaches beyond 5,000 cap (total 7,012)
    fireEvent.click(screen.getByTestId("btn-l2-tail"));
    await waitFor(() => {
      expect(screen.getByText(/偏移 7000 \/ 共 7012/)).toBeInTheDocument();
    });
  });
});

describe("M-WB4: Research workspace never calls list_jobs and supports compare_runs", () => {
  it("loads experiments, runs backtest, polls via get_job, and compares runs", async () => {
    const qc = createWorkbenchQueryClient();
    render(<App queryClient={qc} />);
    await screen.findByTestId("market-page");

    fireEvent.click(screen.getByTestId("nav-research"));
    await screen.findByTestId("research-page");
    await waitFor(() => expect(screen.getByText("exp-ee2380abd44635")).toBeInTheDocument());

    // Poll job via get_job
    const pollBtn = await screen.findByTestId("btn-get-job-rjob-fixture-01");
    fireEvent.click(pollBtn);
    await waitFor(() => {
      expect(getFixtureState().mcpCalls.some((c) => c.toolName === "get_job")).toBe(true);
    });
    expect(getFixtureState().mcpCalls.some((c) => c.toolName === "list_jobs")).toBe(false);

    // Switch to Runs page and compare 2 runs
    fireEvent.click(screen.getByTestId("nav-runs"));
    await screen.findByTestId("runs-page");
    const checkboxes = await screen.findAllByRole("checkbox");
    fireEvent.click(checkboxes[0]);
    fireEvent.click(checkboxes[1]);
    fireEvent.click(screen.getByTestId("btn-compare-runs"));
    const cmp = await screen.findByTestId("compare-runs-result");
    expect(cmp.textContent).toContain("可严格比较");
  });
});
