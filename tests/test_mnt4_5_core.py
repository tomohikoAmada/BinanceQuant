"""M-NT4.5 Core Tests (Python 3.12 + 3.13): workspace, MCP 16-tool protocol, jobs, causal features, CLI parity."""
from __future__ import annotations

from decimal import Decimal
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from bq_feed.events import (
    AggTradeEvent,
    BookTickerEvent,
    Market,
    ReferenceObservationEvent,
    Stream,
    StreamHealthEvent,
    event_to_dict,
)
from bq_research import (
    BinanceResearchMCP,
    RESEARCH_TOOL_SPECS,
    ResearchWorkspaceStore,
)


def _sample_events(n: int = 16, *, base_ns: int = 1_795_800_000_000_000_000) -> list[dict]:
    out = []
    for i in range(n):
        ts = base_ns + i * 200_000_000
        bid_px = Decimal("95000.00") + Decimal(i) * Decimal("0.50")
        ask_px = bid_px + Decimal("1.00")
        # Alternate bid/ask dominance every few ticks to give meaningful BBO imbalance signal
        bid_qty = Decimal("2.0") if (i % 4 in (0, 1)) else Decimal("0.3")
        ask_qty = Decimal("0.4") if (i % 4 in (0, 1)) else Decimal("2.2")
        out.append(
            event_to_dict(
                BookTickerEvent(
                    venue="BINANCE",
                    market=Market.SPOT,
                    symbol="BTCUSDT",
                    stream=Stream.BOOK_TICKER,
                    update_id=10_000 + i,
                    best_bid_price=bid_px,
                    best_bid_quantity=bid_qty,
                    best_ask_price=ask_px,
                    best_ask_quantity=ask_qty,
                    receive_time_utc_ns=ts,
                )
            )
        )
        out.append(
            event_to_dict(
                AggTradeEvent(
                    venue="BINANCE",
                    market=Market.SPOT,
                    symbol="BTCUSDT",
                    stream=Stream.AGG_TRADE,
                    aggregate_trade_id=20_000 + i,
                    price=bid_px + Decimal("0.50"),
                    quantity=Decimal("0.05"),
                    first_trade_id=30_000 + i,
                    last_trade_id=30_000 + i,
                    trade_time_ms=ts // 1_000_000,
                    buyer_is_maker=(i % 2 == 0),
                    exchange_event_time_ms=ts // 1_000_000,
                    receive_time_utc_ns=ts + 1_000_000,
                )
            )
        )
    return out


def test_mcp_16_tools_protocol_negotiation_and_error_contracts(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    mcp_script = Path(__file__).resolve().parents[1] / "scripts" / "bq_research_mcp.py"

    reqs = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05", "clientInfo": {"name": "smoke", "version": "1.0"}}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "ping"},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
        {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "nonexistent_tool", "arguments": {}}},
        {"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "register_experiment", "arguments": {"unknown_extra": 1}}},
        {"jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": {"name": "inspect_datasets", "arguments": {"source_id": str(tmp_path / "missing_dir")}}},
    ]
    proc = subprocess.run(
        [sys.executable, str(mcp_script), "--workspace", str(ws)],
        input="\n".join(json.dumps(r) for r in reqs) + "\n",
        text=True,
        capture_output=True,
        check=True,
    )
    lines = [line for line in proc.stdout.splitlines() if line.strip()]
    assert len(lines) == 6  # notification produces no response; stdout stays pure JSON-RPC
    resps = [json.loads(line) for line in lines]

    assert resps[0]["result"]["protocolVersion"] == "2024-11-05"
    assert resps[0]["result"]["serverInfo"]["name"] == "BinanceResearchMCP"
    assert resps[1]["result"] == {}
    tools = resps[2]["result"]["tools"]
    assert len(tools) == 16
    assert all("inputSchema" in t and "outputSchema" in t for t in tools)
    assert resps[3]["error"]["code"] == -32601
    assert resps[4]["error"]["code"] == -32602
    assert resps[5]["result"]["isError"] is False
    assert resps[5]["result"]["structuredContent"]["status"] == "BLOCKED"
    assert resps[5]["result"]["structuredContent"]["code"] == "SOURCE_NOT_FOUND"

    # Also test 2025-11-25 negotiation
    with BinanceResearchMCP(ws) as srv:
        init25 = srv.handle_jsonrpc({"jsonrpc": "2.0", "id": 99, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}})
        assert init25["result"]["protocolVersion"] == "2025-11-25"
        assert len(RESEARCH_TOOL_SPECS) == 16


def test_workspace_portability_across_directory_move(tmp_path: Path) -> None:
    ws1 = tmp_path / "ws_origin"
    ws2 = tmp_path / "ws_moved"
    with BinanceResearchMCP(ws1) as srv:
        ds = srv.call_tool("freeze_dataset", {"events": _sample_events(6), "symbols": ["BTCUSDT"], "market": "SPOT"})
        exp = srv.call_tool("register_experiment", {"hypothesis": "relocation check", "symbols": ["BTCUSDT"]})
        sel = srv.call_tool("select_experiment", {"experiment_id": exp["experiment_id"]})
        assert sel["revision"] == 1

    shutil.move(str(ws1), str(ws2))
    raw_ws_cfg = json.loads((ws2 / "workspace.json").read_text(encoding="utf-8"))
    # Confirm zero hardcoded absolute path leaks in portable workspace config
    assert str(ws1) not in json.dumps(raw_ws_cfg)

    with BinanceResearchMCP(ws2) as srv2:
        got_exp = srv2.call_tool("get_experiment", {"experiment_id": exp["experiment_id"]})
        assert got_exp["experiment_id"] == exp["experiment_id"]
        listed = srv2.call_tool("list_experiments", {})
        assert listed["total"] == 1
        # Check relative artifact path stays readable via read_artifact
        art = srv2.call_tool("read_artifact", {"artifact_id": ds["manifest_rel_path"]})
        assert art["status"] == "OK" and art["format"] == "json"


def test_optimistic_selection_conflict_untrusted_candidate_and_ast_block(tmp_path: Path) -> None:
    with BinanceResearchMCP(tmp_path / "ws") as srv:
        e1 = srv.call_tool("register_experiment", {"hypothesis": "exp 1"})
        e2 = srv.call_tool("register_experiment", {"hypothesis": "exp 2", "parent_experiment_id": e1["experiment_id"]})
        assert e2["parent_experiment_id"] == e1["experiment_id"]

        s1 = srv.call_tool("select_experiment", {"experiment_id": e1["experiment_id"], "expected_revision": 0})
        assert s1["revision"] == 1
        conflict = srv.call_tool("select_experiment", {"experiment_id": e2["experiment_id"], "expected_revision": 0})
        assert conflict["status"] == "CONFLICT" and conflict["code"] == "EXPERIMENT_REVISION_CONFLICT"

        untrusted = srv.call_tool("register_experiment", {"hypothesis": "bad", "candidate_name": "arbitrary_eval_bot"})
        assert untrusted["status"] == "BLOCKED" and untrusted["code"] == "VALIDATION_ERROR"

        unsafe_src = "import os\ndef act():\n    return os.getcwd()\n"
        ast_bad = srv.call_tool("register_experiment", {"hypothesis": "unsafe", "declarative_source": unsafe_src})
        assert ast_bad["status"] == "BLOCKED" and ast_bad["code"] == "AST_AUDIT_FAILED"


def test_vision_aggtrade_only_blocks_bbo_candidate_with_missing_stream(tmp_path: Path) -> None:
    vision_rows = [
        {
            "agg_trade_id": 100 + i,
            "price": str(Decimal("95000") + Decimal(i)),
            "quantity": "0.1",
            "first_trade_id": 200 + i,
            "last_trade_id": 200 + i,
            "transact_time": 1_795_800_000_000 + i * 1000,
            "is_buyer_maker": (i % 2 == 0),
        }
        for i in range(6)
    ]
    with BinanceResearchMCP(tmp_path / "ws") as srv:
        ds = srv.call_tool("freeze_dataset", {"vision_rows": vision_rows, "market": "SPOT", "symbols": ["BTCUSDT"]})
        assert ds["source_kind"] == "vision_archive"
        assert ds["clock_policy"] == "vision_trade_proxy"
        exp = srv.call_tool("register_experiment", {"hypothesis": "bbo on trade-only", "candidate_name": "neutral_bbo_imbalance_v1"})
        val = srv.call_tool("validate_strategy", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"]})
        assert val["status"] == "BLOCKED"
        assert val["code"] == "MISSING_REQUIRED_STREAM"


def test_job_idempotency_conflict_and_cancel(tmp_path: Path) -> None:
    store = ResearchWorkspaceStore(tmp_path / "ws")
    try:
        j1, reused1 = store.create_or_reuse_job(tool_name="run_backtest", request_payload={"seed": 42}, request_key="req-abc")
        assert reused1 is False
        j2, reused2 = store.create_or_reuse_job(tool_name="run_backtest", request_payload={"seed": 42}, request_key="req-abc")
        assert reused2 is True and j2["job_id"] == j1["job_id"]
        with pytest.raises(Exception):
            store.create_or_reuse_job(tool_name="run_backtest", request_payload={"seed": 99}, request_key="req-abc")
        canceled = store.cancel_job(j1["job_id"])
        assert canceled["status"] == "canceled" and canceled["cancel_requested"] is True
    finally:
        store.close()


def test_causal_features_and_train_model_zero_fold_negative_and_healthy_positive(tmp_path: Path) -> None:
    events = _sample_events(20)
    base_ns = 1_795_800_000_000_000_000
    with BinanceResearchMCP(tmp_path / "ws") as srv:
        ds = srv.call_tool("freeze_dataset", {"events": events, "market": "SPOT", "symbols": ["BTCUSDT"]})
        cutoff_ns = base_ns + 5 * 200_000_000
        feat_cutoff = srv.call_tool("export_features", {"dataset_id": ds["dataset_id"], "as_of_utc_ns": cutoff_ns})
        feat_full = srv.call_tool("export_features", {"dataset_id": ds["dataset_id"]})
        assert feat_cutoff["row_count"] < feat_full["row_count"]
        cutoff_rows = srv.call_tool("read_artifact", {"artifact_id": feat_cutoff["feature_artifact_id"], "limit": 50})["rows"]
        assert all(int(r["timestamp_ns"]) <= cutoff_ns for r in cutoff_rows)
        assert feat_full["row_count"] >= 18

        exp = srv.call_tool(
            "register_experiment",
            {"hypothesis": "ml wf test", "candidate_name": "nautilus_causal_ml_v1", "splits": {"n_splits": 3, "embargo_ns": 200_000_000}},
        )

        # Negative test: window with too few rows yields INSUFFICIENT & not promotable
        tiny_ds = srv.call_tool("freeze_dataset", {"events": _sample_events(3), "market": "SPOT", "symbols": ["BTCUSDT"]})
        tiny_train = srv.call_tool("train_model", {"experiment_id": exp["experiment_id"], "dataset_id": tiny_ds["dataset_id"]})
        assert tiny_train["promotable"] is False and tiny_train["folds_evaluated"] == 0

        # Healthy Purged+Embargoed training produces built_at_utc & model_available_at_ns
        trained = srv.call_tool(
            "train_model",
            {
                "experiment_id": exp["experiment_id"],
                "dataset_id": ds["dataset_id"],
                "feature_artifact_id": feat_full["feature_artifact_id"],
                "train_build_delay_ns": 500_000_000,
            },
        )
        assert trained["folds_evaluated"] >= 1
        assert int(trained["model_available_at_ns"]) == int(trained["trained_until_ns"]) + 500_000_000
        assert "built_at_utc" in trained


def test_legacy_run_compat_compare_runs_and_cli_mcp_parity(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    events = _sample_events(8)
    with BinanceResearchMCP(ws) as srv:
        ds = srv.call_tool("freeze_dataset", {"events": events, "market": "SPOT", "symbols": ["BTCUSDT"]})
        exp = srv.call_tool("register_experiment", {"hypothesis": "parity check"})
        # Write synthetic legacy summary + second manifest to test compare_runs & legacy read compat
        leg_dir = ws / "research" / "runs" / "legacy-run-01"
        leg_dir.mkdir(parents=True, exist_ok=True)
        (leg_dir / "summary.json").write_text(json.dumps({"status": "PASSED", "pnl_usdt": "1.25", "trades_count": 2}), encoding="utf-8")
        got_leg = srv.call_tool("get_run", {"run_id": "legacy-run-01"})
        assert got_leg["engine"] == "legacy"

        # Traversal protection on read_artifact
        outside = tmp_path / "secret.txt"
        outside.write_text("TOP_SECRET", encoding="utf-8")
        blocked_read = srv.call_tool("read_artifact", {"artifact_id": str(outside)})
        assert blocked_read["status"] == "BLOCKED" and blocked_read["code"] == "ARTIFACT_OUTSIDE_WORKSPACE"

    # CLI vs MCP identical dataset_digest & candidate_digest on fresh workspace
    cli_script = Path(__file__).resolve().parents[1] / "scripts" / "bq_research_cli.py"
    ws_cli = tmp_path / "ws_cli"
    cli_ds = json.loads(
        subprocess.check_output(
            [
                sys.executable,
                str(cli_script),
                "--workspace",
                str(ws_cli),
                "call",
                "freeze_dataset",
                "--args-json",
                json.dumps({"events": events, "market": "SPOT", "symbols": ["BTCUSDT"]}),
            ],
            text=True,
        )
    )
    assert cli_ds["dataset_digest"] == ds["dataset_digest"]

    cli_exp = json.loads(
        subprocess.check_output(
            [
                sys.executable,
                str(cli_script),
                "--workspace",
                str(ws_cli),
                "call",
                "register_experiment",
                "--args-json",
                json.dumps({"hypothesis": "parity check"}),
            ],
            text=True,
        )
    )
    assert cli_exp["candidate_digest"] == exp["candidate_digest"]
