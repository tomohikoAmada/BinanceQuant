#!/usr/bin/env python3
"""Stdio JSON-RPC entrypoint for BinanceResearchMCP (M-NT4.5)."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys

# Ensure repo root is importable when launched directly via script path
_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from bq_research.mcp_server import BinanceResearchMCP


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run BinanceResearchMCP over stdio JSON-RPC.")
    parser.add_argument("--workspace", help="Path to local research workspace root", default=None)
    parser.add_argument("--data-root", help="Optional path to Recorder / export dataset directory", default=None)
    args = parser.parse_args(argv)

    with BinanceResearchMCP(workspace_root=args.workspace, data_root=args.data_root) as srv:
        srv.serve_stdio()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
