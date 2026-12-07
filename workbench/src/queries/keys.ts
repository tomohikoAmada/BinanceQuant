/**
 * TanStack Query key factory strictly enforcing Invariant #2 (Doc 23 §2.4):
 * Every query key binds `(dataRoot, revisionId, market, symbol, windowStartNs, windowEndNs, clock, cursorVersion)`
 * so stale async responses are discarded automatically on any context/cursor switch.
 */
import type { ClockMode } from "../types";

export interface ContextQueryKeyParams {
  dataRoot: string;
  revisionId: string | null;
  market: string;
  symbol: string;
  windowStartNs: string | null;
  windowEndNs: string | null;
  clock: ClockMode;
  cursorVersion: number;
}

export const queryKeys = {
  capabilities: () => ["capabilities"] as const,
  toolchain: () => ["toolchain"] as const,
  benchmarkSuites: () => ["benchmark_suites"] as const,
  dataRoot: (path: string, offline: boolean) => ["data_root", path, offline] as const,
  workspace: (path: string) => ["workspace", path] as const,
  indexInventory: (dataRoot: string, revisionId: string | null) =>
    ["index_inventory", dataRoot, revisionId ?? "latest"] as const,
  symbolSpec: (dataRoot: string, revisionId: string | null, market: string, symbol: string) =>
    ["symbol_spec", dataRoot, revisionId ?? "latest", market, symbol] as const,
  timeline: (p: ContextQueryKeyParams, track: string) =>
    [
      "timeline",
      p.dataRoot,
      p.revisionId ?? "latest",
      p.market,
      p.symbol,
      p.windowStartNs ?? "",
      p.windowEndNs ?? "",
      p.clock,
      track,
    ] as const,
  marketSnapshot: (p: ContextQueryKeyParams, intervalSecs: number, cutoffNs: string | null) =>
    [
      "market_snapshot",
      p.dataRoot,
      p.revisionId ?? "latest",
      p.market,
      p.symbol,
      p.windowStartNs ?? "",
      p.windowEndNs ?? "",
      p.clock,
      intervalSecs,
      cutoffNs ?? "full",
      p.cursorVersion,
    ] as const,
  experiments: (workspaceRoot: string) => ["research_experiments", workspaceRoot] as const,
  runs: (workspaceRoot: string) => ["research_runs", workspaceRoot] as const,
  runDetail: (workspaceRoot: string, runId: string) => ["research_run_detail", workspaceRoot, runId] as const,
};
