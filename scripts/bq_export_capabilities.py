#!/usr/bin/env python3
"""Generate and verify aligned M-NT4.6 capability matrix across Recorder MCP (7 tools / 124 endpoints) and BinanceResearchMCP (16 tools)."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from bq_research.mcp_server import RESEARCH_TOOL_SPECS  # noqa: E402

DEFAULT_RECORDER_BIN = Path(
    os.environ.get(
        "BINANCE_DATA_MCP_BIN",
        str(REPO_ROOT.parent / "BinanceMarketDataRecorder" / "mcp" / "bin" / "binance-data-mcp"),
    )
)
OUT_TAURI = REPO_ROOT / "workbench" / "src-tauri" / "resources" / "aligned_capabilities.json"
OUT_FRONTEND = REPO_ROOT / "workbench" / "src" / "generated" / "capabilities.json"

UI_ENTRY_MAP: dict[str, dict[str, Any]] = {
    # Recorder MCP (7 tools)
    "query_market_overview": {
        "server": "recorder",
        "page": "data_catalog",
        "ui_entrypoint": "DataCatalogPage -> Overview & 124-Endpoint Capability Search",
        "sub_actions": ["overview", "capabilities"],
        "execution_modes": ["offline", "online_public"],
        "markets": ["spot", "usdm", "coinm", "options"],
    },
    "manage_local_cache": {
        "server": "recorder",
        "page": "data_catalog",
        "ui_entrypoint": "DataCatalogPage -> Estimate / Prefetch / Jobs (status, estimate, prefetch, list, cancel, resume)",
        "sub_actions": ["status", "estimate", "prefetch", "jobs", "cancel", "resume"],
        "execution_modes": ["offline", "online_public"],
        "markets": ["spot", "usdm", "coinm", "options"],
    },
    "query_klines": {
        "server": "recorder",
        "page": "market_replay",
        "ui_entrypoint": "MarketReplayPage -> Candlestick & Interval Track (recorder / vision / rest)",
        "sub_actions": ["standard", "continuous", "mark", "index", "premium"],
        "execution_modes": ["offline", "online_public"],
        "markets": ["spot", "usdm", "coinm", "options"],
    },
    "query_orderbook": {
        "server": "recorder",
        "page": "market_replay",
        "ui_entrypoint": "MarketReplayPage -> L2 Depth Reconstruction & Top-K Ladder",
        "sub_actions": ["auto", "reconstruct", "live_snapshot"],
        "execution_modes": ["offline", "online_public"],
        "markets": ["spot", "usdm", "coinm", "options"],
    },
    "query_trades_and_liquidations": {
        "server": "recorder",
        "page": "market_replay",
        "ui_entrypoint": "MarketReplayPage -> Tick Trades & Sampled Liquidations Track",
        "sub_actions": ["all", "trades", "liquidations"],
        "execution_modes": ["offline", "online_public"],
        "markets": ["spot", "usdm", "coinm", "options"],
    },
    "query_derivatives_metrics": {
        "server": "recorder",
        "page": "market_replay",
        "ui_entrypoint": "MarketReplayPage -> Funding / Mark / OI / Ratios / Basis Panel",
        "sub_actions": [
            "all",
            "mark_price_funding",
            "open_interest",
            "open_interest_hist",
            "top_long_short_account",
            "top_long_short_position",
            "global_long_short",
            "taker_buy_sell_vol",
            "contract_specs",
            "basis",
            "funding_history",
            "options_mark",
            "options_open_interest",
        ],
        "execution_modes": ["offline", "online_public"],
        "markets": ["usdm", "coinm", "options"],
    },
    "query_public_endpoint": {
        "server": "recorder",
        "page": "market_replay",
        "ui_entrypoint": "MarketReplayPage -> Advanced Public Endpoint Form (124-endpoint catalog)",
        "sub_actions": ["rest_get", "ws_bounded"],
        "execution_modes": ["offline", "online_public"],
        "markets": ["spot", "usdm", "coinm", "options"],
    },
    # BinanceResearchMCP (16 tools)
    "inspect_datasets": {
        "server": "research",
        "page": "data_catalog",
        "ui_entrypoint": "DataCatalogPage & ResearchWorkspacePage -> Dataset Directory Inspector",
        "sub_actions": ["inspect"],
        "execution_modes": ["offline", "research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "freeze_dataset": {
        "server": "research",
        "page": "research_workspace",
        "ui_entrypoint": "MarketReplayPage (Window Action) & ResearchWorkspacePage -> Freeze Dataset Version",
        "sub_actions": ["freeze_window"],
        "execution_modes": ["offline", "research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "register_experiment": {
        "server": "research",
        "page": "research_workspace",
        "ui_entrypoint": "ResearchWorkspacePage -> Experiment & Trusted Candidate Registration Form",
        "sub_actions": ["register"],
        "execution_modes": ["research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "list_experiments": {
        "server": "research",
        "page": "research_workspace",
        "ui_entrypoint": "ResearchWorkspacePage -> Left Lineage Tree & Candidate List",
        "sub_actions": ["list"],
        "execution_modes": ["offline", "research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "get_experiment": {
        "server": "research",
        "page": "research_workspace",
        "ui_entrypoint": "ResearchWorkspacePage -> Center Experiment Spec & Lineage Inspector",
        "sub_actions": ["get"],
        "execution_modes": ["offline", "research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "select_experiment": {
        "server": "research",
        "page": "research_workspace",
        "ui_entrypoint": "ResearchWorkspacePage -> Set Active Experiment (expected_revision check)",
        "sub_actions": ["select"],
        "execution_modes": ["offline", "research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "export_features": {
        "server": "research",
        "page": "research_workspace",
        "ui_entrypoint": "ResearchWorkspacePage -> Causal Feature Export (as-of parquet)",
        "sub_actions": ["export"],
        "execution_modes": ["research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "train_model": {
        "server": "research",
        "page": "research_workspace",
        "ui_entrypoint": "ResearchWorkspacePage -> Purged+Embargoed Walk-Forward Training",
        "sub_actions": ["train"],
        "execution_modes": ["research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "validate_strategy": {
        "server": "research",
        "page": "research_workspace",
        "ui_entrypoint": "ResearchWorkspacePage -> Multi-Gate Causality & Stream Validation Matrix",
        "sub_actions": ["validate"],
        "execution_modes": ["research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "run_backtest": {
        "server": "research",
        "page": "research_workspace",
        "ui_entrypoint": "ResearchWorkspacePage & HistoryComparePage -> Nautilus Backtest Launcher / Rerun",
        "sub_actions": ["run", "rerun"],
        "execution_modes": ["research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "get_job": {
        "server": "research",
        "page": "research_workspace",
        "ui_entrypoint": "Global Job Drawer & ResearchWorkspacePage -> Poll Job Progress",
        "sub_actions": ["poll"],
        "execution_modes": ["offline", "research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "cancel_job": {
        "server": "research",
        "page": "research_workspace",
        "ui_entrypoint": "Global Job Drawer & ResearchWorkspacePage -> Cancel Active Job",
        "sub_actions": ["cancel"],
        "execution_modes": ["offline", "research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "list_runs": {
        "server": "research",
        "page": "history_compare",
        "ui_entrypoint": "HistoryComparePage -> Filterable Run Registry Table",
        "sub_actions": ["list"],
        "execution_modes": ["offline", "research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "get_run": {
        "server": "research",
        "page": "history_compare",
        "ui_entrypoint": "HistoryComparePage -> Run Detail & Drilldown View",
        "sub_actions": ["get"],
        "execution_modes": ["offline", "research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "compare_runs": {
        "server": "research",
        "page": "history_compare",
        "ui_entrypoint": "HistoryComparePage -> 4-Level Run Diff (input/decision/fill/cash)",
        "sub_actions": ["compare"],
        "execution_modes": ["offline", "research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
    "read_artifact": {
        "server": "research",
        "page": "history_compare",
        "ui_entrypoint": "HistoryComparePage & DataCatalogPage -> Paginated Artifact & Audit Row Viewer",
        "sub_actions": ["read_page"],
        "execution_modes": ["offline", "research_sim"],
        "markets": ["SPOT", "USD_M_PERPETUAL"],
    },
}


def _probe_recorder_mcp(recorder_bin: Path, data_dir: Path | None) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str]:
    env = dict(os.environ)
    if data_dir:
        env["BINANCE_MCP_DATA_DIR"] = str(data_dir)
    proc = subprocess.Popen(
        [str(recorder_bin), "serve"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    assert proc.stdin and proc.stdout
    try:
        proc.stdin.write(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {"protocolVersion": "2025-11-25", "clientInfo": {"name": "cap-gen", "version": "1.0"}, "capabilities": {}},
                }
            )
            + "\n"
        )
        proc.stdin.flush()
        init_line = proc.stdout.readline()
        init_resp = json.loads(init_line)
        proto = init_resp["result"]["protocolVersion"]

        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}) + "\n")
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "query_market_overview", "arguments": {"action": "capabilities"}}}) + "\n")
        proc.stdin.flush()

        tools_resp = json.loads(proc.stdout.readline())
        caps_resp = json.loads(proc.stdout.readline())
        tools = tools_resp["result"]["tools"]
        sc = caps_resp["result"].get("structuredContent") or json.loads(caps_resp["result"]["content"][0]["text"])
        caps = sc.get("capabilities") or []
        return tools, caps, proto
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()


def _fallback_static_recorder_tools() -> list[dict[str, Any]]:
    names = sorted([
        "query_klines",
        "query_orderbook",
        "query_trades_and_liquidations",
        "query_derivatives_metrics",
        "query_market_overview",
        "manage_local_cache",
        "query_public_endpoint",
    ])
    return [{"name": n, "description": f"Recorder MCP tool {n}", "inputSchema": {"type": "object"}} for n in names]


def build_aligned_manifest(recorder_bin: Path | None = None, data_dir: Path | None = None) -> dict[str, Any]:
    rec_bin = recorder_bin or DEFAULT_RECORDER_BIN
    rec_source = "static_fallback"
    rec_proto = "2025-11-25"
    if rec_bin.is_file() and os.access(rec_bin, os.X_OK):
        rec_tools, rec_caps, rec_proto = _probe_recorder_mcp(rec_bin, data_dir)
        rec_source = "live_stdio_binary"
    else:
        rec_tools = _fallback_static_recorder_tools()
        rec_caps = []

    res_tools = list(RESEARCH_TOOL_SPECS)

    # Strict alignment verification: fail if ANY tool from either server is missing from UI_ENTRY_MAP!
    missing: list[str] = []
    aligned_entries: list[dict[str, Any]] = []
    for t in rec_tools + res_tools:
        name = str(t["name"])
        meta = UI_ENTRY_MAP.get(name)
        if meta is None:
            missing.append(name)
            continue
        aligned_entries.append(
            {
                "tool": name,
                "description": t.get("description", ""),
                "server": meta["server"],
                "page": meta["page"],
                "ui_entrypoint": meta["ui_entrypoint"],
                "sub_actions": meta["sub_actions"],
                "execution_modes": meta["execution_modes"],
                "markets": meta["markets"],
                "inputSchema": t.get("inputSchema", {}),
                "outputSchema": t.get("outputSchema"),
            }
        )

    if missing:
        raise RuntimeError(f"Unmapped MCP tools lack desktop UI entries in UI_ENTRY_MAP: {missing}")

    canonical_bytes = json.dumps({"tools": aligned_entries, "endpoints_count": len(rec_caps)}, sort_keys=True, separators=(",", ":")).encode("utf-8")
    digest = hashlib.sha256(canonical_bytes).hexdigest()

    return {
        "schema_version": "bq-workbench-aligned-capabilities.v1",
        "app_name": "BinanceResearchWorkbench",
        "recorder_source": rec_source,
        "recorder_protocol": rec_proto,
        "recorder_tools_count": len(rec_tools),
        "recorder_endpoints_count": len(rec_caps),
        "research_tools_count": len(res_tools),
        "total_tools_aligned": len(aligned_entries),
        "aligned_digest": digest,
        "tools": aligned_entries,
        "endpoints_catalog": rec_caps,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Export and verify dual-MCP aligned capability manifest for M-NT4.6.")
    parser.add_argument("--recorder-bin", default=None)
    parser.add_argument("--data-dir", default=os.environ.get("BINANCE_MCP_DATA_DIR") or str(Path.home() / "binance-mcp-data"))
    parser.add_argument("--verify-only", action="store_true", help="Fail if committed aligned_capabilities.json drifts from live schemas")
    args = parser.parse_args(argv)

    data_dir = Path(args.data_dir) if Path(args.data_dir).is_dir() else None
    manifest = build_aligned_manifest(Path(args.recorder_bin) if args.recorder_bin else None, data_dir)

    if args.verify_only:
        existing = json.loads(OUT_TAURI.read_text(encoding="utf-8"))
        # Compare tool digests (even if static vs live endpoint catalog differs on headless CI without Go binary)
        existing_tools_hash = hashlib.sha256(
            json.dumps(existing["tools"], sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        live_tools_hash = hashlib.sha256(
            json.dumps(manifest["tools"], sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        # Verify tool names always match cleanly in sorted order, plus research tool schemas verbatim!
        existing_names = sorted(t["tool"] for t in existing["tools"])
        live_names = sorted(t["tool"] for t in manifest["tools"])
        if existing_names != live_names:
            raise SystemExit(f"Capability alignment drift detected! existing={existing_names} != live={live_names}")
        existing_res = [t for t in existing["tools"] if t.get("server") == "research"]
        live_res = [t for t in manifest["tools"] if t.get("server") == "research"]
        if hashlib.sha256(json.dumps(existing_res, sort_keys=True, separators=(",", ":")).encode()).hexdigest() != hashlib.sha256(json.dumps(live_res, sort_keys=True, separators=(",", ":")).encode()).hexdigest():
            raise SystemExit("Research MCP schemas drifted from aligned_capabilities.json; re-run scripts/bq_export_capabilities.py")
        if manifest["recorder_source"] == "live_stdio_binary" and existing_tools_hash != live_tools_hash:
            raise SystemExit("Live MCP schemas drifted from aligned_capabilities.json; re-run scripts/bq_export_capabilities.py")
        print(f"OK aligned ({manifest['total_tools_aligned']} tools verified, {existing.get('recorder_endpoints_count', 0)} endpoints)")
        return 0

    OUT_TAURI.parent.mkdir(parents=True, exist_ok=True)
    OUT_FRONTEND.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    OUT_TAURI.write_text(payload, encoding="utf-8")
    OUT_FRONTEND.write_text(payload, encoding="utf-8")
    print(f"Wrote {OUT_TAURI} & {OUT_FRONTEND}: {manifest['total_tools_aligned']} tools, {manifest['recorder_endpoints_count']} endpoints, digest={manifest['aligned_digest'][:16]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
