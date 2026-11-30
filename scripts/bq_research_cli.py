#!/usr/bin/env python3
"""CLI parity interface over BinanceResearchMCP tools (M-NT4.5)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from bq_research.mcp_server import BinanceResearchMCP, RESEARCH_TOOL_SPECS


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="CLI parity runner for BinanceResearchMCP tools.")
    parser.add_argument("--workspace", required=True, help="Path to research workspace root")
    parser.add_argument("--data-root", default=None, help="Optional dataset root")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("list-tools", help="List available MCP tool schemas")
    call_p = sub.add_parser("call", help="Invoke any BinanceResearchMCP tool identically to MCP")
    call_p.add_argument("tool", choices=[s["name"] for s in RESEARCH_TOOL_SPECS])
    call_p.add_argument("--args-json", default="{}", help="JSON object of tool arguments")
    call_p.add_argument("--args-file", default=None, help="Path to JSON file of tool arguments")

    args = parser.parse_args(argv)
    if args.command == "list-tools":
        print(json.dumps(RESEARCH_TOOL_SPECS, indent=2, sort_keys=True))
        return 0

    raw_args: dict[str, Any]
    if args.args_file:
        raw_args = json.loads(Path(args.args_file).read_text(encoding="utf-8"))
    else:
        raw_args = json.loads(args.args_json)

    with BinanceResearchMCP(workspace_root=args.workspace, data_root=args.data_root) as srv:
        out = srv.call_tool(args.tool, raw_args)
    print(json.dumps(out, separators=(",", ":"), sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
