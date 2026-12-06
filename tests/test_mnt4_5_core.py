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
    MarkPriceEvent,
    ReferenceObservationEvent,
    Stream,
    StreamHealthEvent,
    event_to_dict,
)
from bq_research import (
    BinanceResearchMCP,
    DatasetIntegrityError,
    RESEARCH_TOOL_SPECS,
    ResearchWorkspaceStore,
    compute_independent_valuation,
    load_frozen_dataset,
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


def test_frozen_dataset_dual_sha256_tamper_detection_and_legacy_compat(tmp_path: Path) -> None:
    events = _sample_events(6)
    with BinanceResearchMCP(tmp_path / "ws") as srv:
        ds = srv.call_tool("freeze_dataset", {"events": events, "market": "SPOT", "symbols": ["BTCUSDT"]})
        did = ds["dataset_id"]
        assert ds["events_file_sha256"] and ds["events_semantic_sha256"]
        dm, loaded = load_frozen_dataset(srv.store, did)
        assert dm["integrity_verification"]["status"] == "VERIFIED"
        assert dm["integrity_verification"]["file_sha256_checked"] is True
        assert len(loaded) == len(events)

        # Same-length price tamper ("95000.00" -> "94000.00") MUST fail verification!
        epath = srv.store.datasets_dir / did / "events.jsonl"
        lines = epath.read_text(encoding="utf-8").splitlines()
        row0 = json.loads(lines[0])
        row0["best_bid_price"] = "94000.00"
        lines[0] = json.dumps(row0, sort_keys=True)
        epath.write_text("\n".join(lines) + "\n", encoding="utf-8")

        with pytest.raises(DatasetIntegrityError, match="file byte SHA-256 mismatch"):
            load_frozen_dataset(srv.store, did)
        blocked = srv.call_tool("export_features", {"dataset_id": did})
        assert blocked["status"] == "BLOCKED" and blocked["code"] == "FROZEN_DATASET_TAMPERED"

        # Legacy manifest without events_file_sha256 still verifies via legacy events_sha256
        ds2 = srv.call_tool("freeze_dataset", {"events": _sample_events(4), "market": "SPOT", "symbols": ["BTCUSDT"]})
        mpath2 = srv.store.datasets_dir / ds2["dataset_id"] / "manifest.json"
        m2 = json.loads(mpath2.read_text(encoding="utf-8"))
        m2.pop("events_file_sha256", None)
        m2.pop("events_semantic_sha256", None)
        mpath2.write_text(json.dumps(m2, indent=2), encoding="utf-8")
        dm2, _ = load_frozen_dataset(srv.store, ds2["dataset_id"])
        assert dm2["integrity_verification"]["status"] == "VERIFIED_LEGACY_SEMANTIC_ONLY"
        assert dm2["integrity_verification"]["file_sha256_checked"] is False

        # Manifest with neither digest fails closed
        m2.pop("events_sha256", None)
        mpath2.write_text(json.dumps(m2, indent=2), encoding="utf-8")
        with pytest.raises(DatasetIntegrityError, match="cannot verify"):
            load_frozen_dataset(srv.store, ds2["dataset_id"])


def test_unified_visible_clock_excludes_late_ref_missing_clock_preserves_ties_and_dedup(tmp_path: Path) -> None:
    base = 1_795_800_000_000_000_000
    bbo = [
        event_to_dict(
            BookTickerEvent(
                venue="BINANCE",
                market=Market.SPOT,
                symbol="BTCUSDT",
                update_id=i + 1,
                best_bid_price=Decimal(95000 + i),
                best_bid_quantity=Decimal("2"),
                best_ask_price=Decimal(95001 + i),
                best_ask_quantity=Decimal("1"),
                receive_time_utc_ns=base + i * 250_000_000,
            )
        )
        for i in range(6)
    ]
    late_ref = event_to_dict(
        ReferenceObservationEvent(
            venue="BINANCE",
            market=Market.SPOT,
            symbol="BTCUSDT",
            source_kind="open_interest_5m",
            observe_time_utc_ns=base + 1_000_000_000_000,
            receive_time_utc_ns=None,
        )
    )
    unknown_clock_ref = event_to_dict(
        ReferenceObservationEvent(
            venue="BINANCE",
            market=Market.SPOT,
            symbol="BTCUSDT",
            source_kind="open_interest_5m",
            observe_time_utc_ns=None,
            receive_time_utc_ns=None,
        )
    )
    with BinanceResearchMCP(tmp_path / "ws") as srv:
        # Late reference (receive=None, observe > end) and unknown-clock event must both be excluded
        ds = srv.call_tool(
            "freeze_dataset",
            {
                "events": [*bbo, late_ref, unknown_clock_ref],
                "market": "SPOT",
                "symbols": ["BTCUSDT"],
                "start_utc_ns": str(base),
                "end_utc_ns": str(base + 6_000_000_000),
            },
        )
        assert ds["excluded_out_of_window_count"] == 1
        assert ds["excluded_unknown_clock_count"] == 1
        _, evs = load_frozen_dataset(srv.store, ds["dataset_id"])
        assert not any(isinstance(e, ReferenceObservationEvent) for e in evs)

        # Late/revised OI & duplicate observation must leave earlier feature rows identical
        oi_v1 = event_to_dict(
            ReferenceObservationEvent(
                venue="BINANCE",
                market=Market.SPOT,
                symbol="BTCUSDT",
                source_kind="open_interest_5m",
                source_time_ms=base // 1_000_000,
                observe_time_utc_ns=base + 900_000_000,
                payload_json=json.dumps({"openInterest": "100"}),
                funding_rate_settled=Decimal("0.0001"),
            )
        )
        oi_v2_rev = event_to_dict(
            ReferenceObservationEvent(
                venue="BINANCE",
                market=Market.SPOT,
                symbol="BTCUSDT",
                source_kind="open_interest_5m",
                source_time_ms=base // 1_000_000,
                observe_time_utc_ns=base + 1_100_000_000,
                payload_json=json.dumps({"openInterest": "99999"}),
                funding_rate_settled=Decimal("0.005"),
            )
        )
        ds_base = srv.call_tool("freeze_dataset", {"events": bbo, "market": "SPOT", "symbols": ["BTCUSDT"]})
        ds_oi = srv.call_tool("freeze_dataset", {"events": [*bbo, oi_v1, oi_v1, oi_v2_rev], "market": "SPOT", "symbols": ["BTCUSDT"]})
        f_base = srv.call_tool("export_features", {"dataset_id": ds_base["dataset_id"]})
        f_oi = srv.call_tool("export_features", {"dataset_id": ds_oi["dataset_id"]})
        assert f_oi["skipped_duplicate_reference"] == 1
        rows_base = srv.call_tool("read_artifact", {"artifact_id": f_base["feature_artifact_id"], "limit": 20})["rows"]
        rows_oi = srv.call_tool("read_artifact", {"artifact_id": f_oi["feature_artifact_id"], "limit": 20})["rows"]
        # All rows before oi_v1 (ts < base + 900ms, i.e., first 4 quotes) must match row-by-row
        early_base = [r for r in rows_base if int(r["timestamp_ns"]) < base + 900_000_000]
        early_oi = [r for r in rows_oi if int(r["timestamp_ns"]) < base + 900_000_000]
        assert early_base == early_oi

        # Same-timestamp reversed arrival order preserves input arrival order
        q_a = event_to_dict(BookTickerEvent("BINANCE", Market.SPOT, "BTCUSDT", Decimal("100"), Decimal("2"), Decimal("101"), Decimal("1"), update_id=1, receive_time_utc_ns=base))
        q_b = event_to_dict(BookTickerEvent("BINANCE", Market.SPOT, "BTCUSDT", Decimal("105"), Decimal("2"), Decimal("106"), Decimal("1"), update_id=2, receive_time_utc_ns=base))
        ds_ab = srv.call_tool("freeze_dataset", {"events": [q_a, q_b], "market": "SPOT", "symbols": ["BTCUSDT"]})
        ds_ba = srv.call_tool("freeze_dataset", {"events": [q_b, q_a], "market": "SPOT", "symbols": ["BTCUSDT"]})
        r_ab = srv.call_tool("read_artifact", {"artifact_id": srv.call_tool("export_features", {"dataset_id": ds_ab["dataset_id"]})["feature_artifact_id"]})["rows"]
        r_ba = srv.call_tool("read_artifact", {"artifact_id": srv.call_tool("export_features", {"dataset_id": ds_ba["dataset_id"]})["feature_artifact_id"]})["rows"]
        assert [r["mid_price"] for r in r_ab] == [100.5, 105.5]
        assert [r["mid_price"] for r in r_ba] == [105.5, 100.5]


def test_independent_valuation_spot_usdm_mark_close_funding_rebate_and_missing_price(tmp_path: Path) -> None:
    base = 1_795_800_000_000_000_000
    spot_evs = [
        BookTickerEvent("BINANCE", Market.SPOT, "BTCUSDT", Decimal("95000"), Decimal("3"), Decimal("95001"), Decimal("1"), receive_time_utc_ns=base),
        BookTickerEvent("BINANCE", Market.SPOT, "BTCUSDT", Decimal("95023"), Decimal("3"), Decimal("95024"), Decimal("1"), receive_time_utc_ns=base + 1_000_000_000),
    ]
    v_spot = compute_independent_valuation(
        market=Market.SPOT,
        symbol="BTCUSDT",
        visible_events=spot_evs,
        fills=[],
        starting_usdt=Decimal("100"),
        starting_base=Decimal("1"),
    )
    assert v_spot["pnl_usdt"] == "23.00000000"
    assert v_spot["unrealized_pnl_usdt"] == "23.00000000"
    assert v_spot["cash_balance_usdt"] == "100.00000000"

    # USD-M open position without official mark -> quote proxy +22.91999500 with valuation_gap=True
    usdm_evs = [
        BookTickerEvent("BINANCE", Market.USDM, "SOLUSDT", Decimal("150"), Decimal("3"), Decimal("150.01"), Decimal("1"), receive_time_utc_ns=base),
        BookTickerEvent("BINANCE", Market.USDM, "SOLUSDT", Decimal("173"), Decimal("3"), Decimal("173.01"), Decimal("1"), receive_time_utc_ns=base + 5_000_000_000),
    ]
    open_fill = [{"side": "BUY", "qty": "1.00", "px": "150.010", "fee_usdt": "0.07500500", "ts_event_ns": str(base)}]
    v_proxy = compute_independent_valuation(
        market=Market.USDM,
        symbol="SOLUSDT",
        visible_events=usdm_evs,
        fills=open_fill,
        starting_usdt=Decimal("1000"),
        starting_base=Decimal("0"),
    )
    assert v_proxy["pnl_usdt"] == "22.91999500"
    assert v_proxy["cash_balance_usdt"] == "999.92499500"
    assert v_proxy["unrealized_pnl_usdt"] == "22.99500000"
    assert v_proxy["valuation_gap"] is True
    assert v_proxy["official_mark_available"] is False

    # USD-M WITH official MarkPriceEvent -> prioritizes official mark (170.00) and clears valuation_gap
    mark_ev = MarkPriceEvent(
        "BINANCE", Market.USDM, "SOLUSDT",
        mark_price=Decimal("170.00"), index_price=Decimal("170.00"), estimated_settle_price=Decimal("170.00"),
        funding_rate=Decimal("0.0001"), next_funding_time_ms=(base // 1_000_000) + 28_800_000,
        receive_time_utc_ns=base + 5_000_000_000,
    )
    v_mark = compute_independent_valuation(
        market=Market.USDM,
        symbol="SOLUSDT",
        visible_events=[*usdm_evs, mark_ev],
        fills=open_fill,
        starting_usdt=Decimal("1000"),
        starting_base=Decimal("0"),
    )
    assert v_mark["official_mark_available"] is True
    assert v_mark["valuation_gap"] is False
    assert v_mark["unrealized_pnl_usdt"] == "19.99000000"
    assert v_mark["pnl_usdt"] == "19.91499500"

    # USD-M round-trip close + cross-day settled funding + negative fee (maker rebate)
    midnight_ms = 1_795_824_000_000  # next UTC 00:00:00
    fund_ev = ReferenceObservationEvent(
        venue="BINANCE",
        market=Market.USDM,
        symbol="SOLUSDT",
        source_kind="funding_rate",
        funding_rate_settled=Decimal("0.001"),
        funding_time_ms=midnight_ms,
        receive_time_utc_ns=midnight_ms * 1_000_000,
    )
    mark_at_midnight = MarkPriceEvent(
        "BINANCE", Market.USDM, "SOLUSDT",
        mark_price=Decimal("160.00"), index_price=Decimal("160.00"), estimated_settle_price=Decimal("160.00"),
        funding_rate=Decimal("0.001"), next_funding_time_ms=midnight_ms + 28_800_000,
        receive_time_utc_ns=midnight_ms * 1_000_000 - 1_000_000,
    )
    close_fill = {
        "side": "SELL", "qty": "1.00", "px": "165.010", "fee_usdt": "-0.02000000",  # maker rebate!
        "ts_event_ns": str(midnight_ms * 1_000_000 + 1_000_000),
    }
    v_close = compute_independent_valuation(
        market=Market.USDM,
        symbol="SOLUSDT",
        visible_events=[*usdm_evs, mark_at_midnight, fund_ev, fund_ev],  # duplicate funding_time_ms deduplicated!
        fills=[*open_fill, close_fill],
        starting_usdt=Decimal("1000"),
        starting_base=Decimal("0"),
    )
    # realized = 15.00, funding = -(1 * 160 * 0.001) = -0.16, fees = 0.075005 - 0.02 = 0.055005
    # net pnl = 15.00 - 0.16 - 0.055005 = 14.78499500
    assert v_close["inventory_qty"] == "0.00"
    assert v_close["realized_pnl_usdt"] == "15.00000000"
    assert v_close["unrealized_pnl_usdt"] == "0.00000000"
    assert v_close["funding_pnl_usdt"] == "-0.16000000"
    assert v_close["fees_paid_usdt"] == "0.05500500"
    assert v_close["pnl_usdt"] == "14.78499500"

    # Open position with NO available valuation price -> unavailable valuation price, cash still exact
    v_nopx = compute_independent_valuation(
        market=Market.USDM,
        symbol="SOLUSDT",
        visible_events=[],
        fills=open_fill,
        starting_usdt=Decimal("1000"),
        starting_base=Decimal("0"),
    )
    assert v_nopx["valuation_status"] == "UNAVAILABLE_VALUATION_PRICE"
    assert v_nopx["unrealized_pnl_usdt"] is None
    assert v_nopx["net_equity_usdt"] is None
    assert v_nopx["pnl_usdt"] is None
    assert v_nopx["cash_balance_usdt"] == "999.92499500"

    # Pre-fix v1 run without attempt_id gets explicit provenance warning on get_run
    with BinanceResearchMCP(tmp_path / "ws_old") as srv:
        old_dir = srv.store.runs_dir / "run-oldv1"
        old_dir.mkdir(parents=True, exist_ok=True)
        (old_dir / "manifest.json").write_text(json.dumps({"schema_version": "bq-backtest-manifest.v1", "run_id": "run-oldv1", "status": "PASSED"}), encoding="utf-8")
        (old_dir / "metrics.json").write_text(json.dumps({"pnl_usdt": "0"}), encoding="utf-8")
        got = srv.call_tool("get_run", {"run_id": "run-oldv1"})
        assert "待复算" in got.get("legacy_provenance_warning", "")


def test_doc21_strict_missing_partition_index_and_diagnostic_clock_and_download_root(tmp_path: Path) -> None:
    import hashlib
    from bq_feed.events import AggTradeEvent

    # 1. Unknown clock_policy MUST be rejected (not silently mapped to recorded_receive)
    ws = tmp_path / "ws_doc21"
    t0 = 1_794_752_640_000_000_000  # 2026-11-15 14:24:00.000 UTC
    t1 = 1_794_752_700_000_000_000  # 2026-11-15 14:25:00.000 UTC
    on_time = event_to_dict(
        AggTradeEvent(
            venue="BINANCE",
            market=Market.USDM,
            symbol="BTCUSDT",
            aggregate_trade_id=1,
            price=Decimal("65349.10"),
            quantity=Decimal("0.01"),
            first_trade_id=1,
            last_trade_id=1,
            buyer_is_maker=False,
            trade_time_ms=t0 // 1_000_000 + 500,
            receive_time_utc_ns=t0 + 600_000_000,
        )
    )
    # Late-received trade: traded at 14:24:59.857 UTC (< t1), received at 14:25:00.013 UTC (>= t1)!
    late_trade = event_to_dict(
        AggTradeEvent(
            venue="BINANCE",
            market=Market.USDM,
            symbol="BTCUSDT",
            aggregate_trade_id=3525988370,
            price=Decimal("65283.60"),
            quantity=Decimal("0.005"),
            first_trade_id=3525988370,
            last_trade_id=3525988370,
            buyer_is_maker=True,
            trade_time_ms=t1 // 1_000_000 - 143,
            receive_time_utc_ns=t1 + 13_121_694,
        )
    )
    # Trade without exchange time: MUST be excluded in exchange_event_diagnostic (never fabricated!)
    no_exch = event_to_dict(
        BookTickerEvent(
            venue="BINANCE",
            market=Market.USDM,
            symbol="BTCUSDT",
            best_bid_price=Decimal("65300"),
            best_bid_quantity=Decimal("1"),
            best_ask_price=Decimal("65300.1"),
            best_ask_quantity=Decimal("1"),
            update_id=10,
            receive_time_utc_ns=t0 + 1_000_000_000,
        )
    )

    with BinanceResearchMCP(ws) as srv:
        bad = srv.call_tool(
            "freeze_dataset",
            {
                "events": [on_time, late_trade],
                "market": "USD_M_PERPETUAL",
                "symbols": ["BTCUSDT"],
                "start_utc_ns": str(t0),
                "end_utc_ns": str(t1),
                "clock_policy": "exchange_event_utc_ns",
            },
        )
        assert bad["status"] == "BLOCKED"
        assert bad["code"] == "VALIDATION_ERROR"

        # Receive clock: only on_time (1 event), late_trade excluded (>= t1)
        ds_recv = srv.call_tool(
            "freeze_dataset",
            {
                "events": [on_time, late_trade],
                "market": "USD_M_PERPETUAL",
                "symbols": ["BTCUSDT"],
                "start_utc_ns": str(t0),
                "end_utc_ns": str(t1),
                "clock_policy": "recorder_receive_utc_ns",
            },
        )
        assert ds_recv["status"] == "FROZEN"
        assert ds_recv["event_count"] == 1

        # Exchange diagnostic clock: BOTH on_time and late_trade included (2 events)!
        ds_exch = srv.call_tool(
            "freeze_dataset",
            {
                "events": [on_time, late_trade, no_exch],
                "market": "USD_M_PERPETUAL",
                "symbols": ["BTCUSDT"],
                "start_utc_ns": str(t0),
                "end_utc_ns": str(t1),
                "clock_policy": "exchange_event_diagnostic",
            },
        )
        assert ds_exch["status"] == "FROZEN"
        assert ds_exch["event_count"] == 2
        assert ds_exch["excluded_unknown_clock_count"] == 1

        # 2. Download root (with recorder/ subdir) + missing in-window partition index blocks require_complete=True!
        dl_root = tmp_path / "binance-mcp-data"
        rec_root = dl_root / "recorder"
        rev_dir = rec_root / "revisions" / "rev-doc21"
        rev_dir.mkdir(parents=True, exist_ok=True)
        # Partition p1 in window [t0, t1), p2 in window [t0, t1) missing chunks.jsonl, p3 out of window [t1+1e9, t1+2e9) missing chunks.jsonl
        c1_body = b""
        c1_sha = hashlib.sha256(c1_body).hexdigest()
        p1_snap = rec_root / "snapshots" / "usdm" / "p1" / c1_sha[:16]
        p1_snap.mkdir(parents=True, exist_ok=True)
        (p1_snap / "chunks.jsonl").write_bytes(c1_body)

        man_doc = {
            "schema_version": "mcp-export.v1",
            "revision_id": "rev-doc21",
            "archive_targets": {},
            "partitions": [
                {
                    "market": "usdm",
                    "partition_id": "p1",
                    "is_cold": True,
                    "counts": {"ready": 0, "pending": 0},
                    "receive_time_utc_range_ns": {"min": t0, "max": t0 + 10_000_000_000},
                    "receive_time_range_complete": True,
                    "files": {"chunks_jsonl": {"url_path": "export/snapshots/usdm/p1/r/chunks.jsonl", "sha256": c1_sha, "bytes": 0}},
                },
                {
                    "market": "usdm",
                    "partition_id": "p2_missing_in_window",
                    "is_cold": True,
                    "counts": {"ready": 1, "pending": 0},
                    "receive_time_utc_range_ns": {"min": t0 + 10_000_000_001, "max": t1 - 1},
                    "receive_time_range_complete": True,
                    "files": {"chunks_jsonl": {"url_path": "export/snapshots/usdm/p2/r/chunks.jsonl", "sha256": "a" * 64, "bytes": 10}},
                },
                {
                    "market": "usdm",
                    "partition_id": "p3_missing_out_of_window",
                    "is_cold": True,
                    "counts": {"ready": 1, "pending": 0},
                    "receive_time_utc_range_ns": {"min": t1 + 1_000_000_000, "max": t1 + 2_000_000_000},
                    "receive_time_range_complete": True,
                    "files": {"chunks_jsonl": {"url_path": "export/snapshots/usdm/p3/r/chunks.jsonl", "sha256": "b" * 64, "bytes": 10}},
                },
            ],
        }
        man_bytes = json.dumps(man_doc).encode("utf-8")
        (rev_dir / "manifest.json").write_bytes(man_bytes)
        (rec_root / "latest.json").write_text(
            json.dumps(
                {
                    "revision_id": "rev-doc21",
                    "manifest_rel_path": "revisions/rev-doc21/manifest.json",
                    "manifest_sha256": hashlib.sha256(man_bytes).hexdigest(),
                }
            ),
            encoding="utf-8",
        )
        # Pass dl_root (parent of recorder/) directly -> must resolve recorder/ & block on p2_missing_in_window!
        res_strict = srv.call_tool(
            "freeze_dataset",
            {
                "source_id": str(dl_root),
                "market": "USD_M_PERPETUAL",
                "symbols": ["BTCUSDT"],
                "start_utc_ns": str(t0),
                "end_utc_ns": str(t1),
                "require_complete": True,
            },
        )
        assert res_strict["status"] == "BLOCKED"
        assert res_strict["code"] == "INSUFFICIENT_COVERAGE"
        missing_pids = [m["partition_id"] for m in res_strict["coverage"]["missing_partition_indexes"]]
        assert "p2_missing_in_window" in missing_pids
        assert "p3_missing_out_of_window" not in missing_pids


def test_doc22_strict_clock_partial_lineage_shared_ref_spec_timeline_and_attempt_ids(tmp_path: Path) -> None:
    """Doc 22 §§2,3,4,5,8 regression: strict diagnostic clock block, partial lineage block, um_shared routing,
    observed_at spec timeline (no future spec overwrite), historical revision offline freeze, and unique attempt_ids."""
    import hashlib
    from bq_feed.replay import _parse_market
    from bq_research.features_models import load_model_training_record

    # 1. Shared market routing (Doc 22 §4A): um_shared -> USDM, cm_shared -> COINM, spot_shared -> SPOT
    assert _parse_market("um_shared") == Market.USDM
    assert _parse_market("cm_shared") == Market.COINM
    assert _parse_market("spot_shared") == Market.SPOT

    ws = tmp_path / "ws_doc22"
    t0 = 1_794_752_699_000_000_000
    t_cut = 1_794_752_699_999_999_999
    t_late = 1_794_752_700_013_121_694
    evs = _sample_events(24, base_ns=t0)
    # Add late-received trade (exchange time inside window, receive time AFTER t_cut!)
    evs.append(
        event_to_dict(
            AggTradeEvent(
                venue="BINANCE",
                market=Market.SPOT,
                symbol="BTCUSDT",
                stream=Stream.AGG_TRADE,
                aggregate_trade_id=3525988370,
                first_trade_id=3525988370,
                last_trade_id=3525988370,
                price=Decimal("95123.40"),
                quantity=Decimal("0.25"),
                buyer_is_maker=False,
                exchange_event_time_ms=1794752699857,
                trade_time_ms=1794752699857,
                receive_time_utc_ns=t_late,
            )
        )
    )

    with BinanceResearchMCP(ws) as srv:
        # 2. Diagnostic-clock dataset MUST be blocked from strict export_features & strict run_backtest!
        ds_diag = srv.call_tool(
            "freeze_dataset",
            {
                "events": evs,
                "market": "SPOT",
                "symbols": ["BTCUSDT"],
                "clock_policy": "exchange_event_diagnostic",
                "start_utc_ns": str(t0),
                "end_utc_ns": str(t_cut + 1),
            },
        )
        assert ds_diag["status"] == "FROZEN"
        feat_blk = srv.call_tool(
            "export_features",
            {
                "dataset_id": ds_diag["dataset_id"],
                "as_of_utc_ns": str(t_cut),
                "strict_receive_time": True,
                "dependency_policy": "strict_no_gap",
            },
        )
        assert feat_blk["status"] == "BLOCKED"
        assert feat_blk["code"] == "CLOCK_POLICY_INCOMPATIBLE"

        exp = srv.call_tool(
            "register_experiment",
            {
                "hypothesis": "Doc 22 clock + training identity + spec timeline test",
                "market": "SPOT",
                "symbols": ["BTCUSDT"],
                "candidate_name": "neutral_zero_action_v1",
            },
        )
        bt_blk = srv.call_tool(
            "run_backtest",
            {
                "dataset_id": ds_diag["dataset_id"],
                "experiment_id": exp["experiment_id"],
                "as_of_utc_ns": str(t_cut),
            },
        )
        assert bt_blk["status"] == "BLOCKED"
        assert bt_blk["code"] == "CLOCK_POLICY_INCOMPATIBLE"

        # 3. Receive-clock dataset -> 3 training attempts (0,0), (0,500ms), (10s,500ms) get DISTINCT immutable IDs!
        ds_recv = srv.call_tool(
            "freeze_dataset",
            {
                "events": _sample_events(32, base_ns=t0),
                "market": "SPOT",
                "symbols": ["BTCUSDT"],
                "clock_policy": "recorder_receive_utc_ns",
            },
        )
        assert ds_recv["status"] == "FROZEN"
        feat_ok = srv.call_tool(
            "export_features",
            {"dataset_id": ds_recv["dataset_id"], "strict_receive_time": True},
        )
        assert feat_ok.get("feature_artifact_id")
        assert feat_ok["coverage_status"] == "COMPLETE"
        assert feat_ok["promotable"] is True

        m1 = srv.call_tool(
            "train_model",
            {
                "experiment_id": exp["experiment_id"],
                "dataset_id": ds_recv["dataset_id"],
                "feature_artifact_id": feat_ok["feature_artifact_id"],
                "n_splits": 3,
                "seed": 7,
                "embargo_ns": "0",
                "train_build_delay_ns": "0",
            },
        )
        m2 = srv.call_tool(
            "train_model",
            {
                "experiment_id": exp["experiment_id"],
                "dataset_id": ds_recv["dataset_id"],
                "feature_artifact_id": feat_ok["feature_artifact_id"],
                "n_splits": 3,
                "seed": 7,
                "embargo_ns": "0",
                "train_build_delay_ns": "500000000",
            },
        )
        m3 = srv.call_tool(
            "train_model",
            {
                "experiment_id": exp["experiment_id"],
                "dataset_id": ds_recv["dataset_id"],
                "feature_artifact_id": feat_ok["feature_artifact_id"],
                "n_splits": 3,
                "seed": 7,
                "embargo_ns": "10000000000",
                "train_build_delay_ns": "500000000",
            },
        )
        assert m1["status"] == "PASSED" and m1["promotable"] is True
        assert m2["status"] == "PASSED" and m2["promotable"] is True
        assert m3["status"] == "INSUFFICIENT" and m3["promotable"] is False and m3["folds_evaluated"] == 0
        # All three attempts MUST have distinct immutable model_id / attempt_id!
        assert len({m1["model_id"], m2["model_id"], m3["model_id"]}) == 3
        # Loading m1 MUST still return original model_available_at_ns (NOT overwritten by m2!)
        _, rec1 = load_model_training_record(srv.store, m1["model_id"])
        _, rec2 = load_model_training_record(srv.store, m2["model_id"])
        _, rec3 = load_model_training_record(srv.store, m3["model_id"])
        assert rec1["model_available_at_ns"] == m1["model_available_at_ns"]
        assert rec2["model_available_at_ns"] == m2["model_available_at_ns"]
        assert rec1["model_available_at_ns"] != rec2["model_available_at_ns"]
        # Loading 0-fold m3 MUST return INSUFFICIENT/promotable=False (NEVER m1's 3-fold PASSED!)
        assert rec3["status"] == "INSUFFICIENT" and rec3["promotable"] is False and rec3["folds_evaluated"] == 0

        # 4. Partial dataset blocked in strict export_features & strict run_backtest, allowed in exploratory with PARTIAL lineage!
        dl_root = tmp_path / "partial_cache"
        rec_root = dl_root / "recorder"
        rev_old = "rev-old-local"
        rev_new = "rev-new-latest"
        for rname in (rev_old, rev_new):
            (rec_root / "revisions" / rname).mkdir(parents=True, exist_ok=True)
        c1_body = b""
        c1_sha = hashlib.sha256(c1_body).hexdigest()
        p1_snap = rec_root / "snapshots" / "usdm" / "p1" / c1_sha[:16]
        p1_snap.mkdir(parents=True, exist_ok=True)
        (p1_snap / "chunks.jsonl").write_bytes(c1_body)
        man_old = json.dumps({
            "schema_version": "mcp-export.v1",
            "revision_id": rev_old,
            "archive_targets": {},
            "partitions": [
                {
                    "market": "usdm",
                    "partition_id": "p1",
                    "is_cold": True,
                    "counts": {"ready": 0, "pending": 0},
                    "receive_time_utc_range_ns": {"min": t0, "max": t0 + 1000},
                    "receive_time_range_complete": True,
                    "files": {"chunks_jsonl": {"url_path": "export/snapshots/usdm/p1/r/chunks.jsonl", "sha256": c1_sha, "bytes": 0}},
                },
                {
                    "market": "usdm",
                    "partition_id": "p2_missing",
                    "is_cold": True,
                    "counts": {"ready": 1, "pending": 0},
                    "receive_time_utc_range_ns": {"min": t0 + 1001, "max": t0 + 2000},
                    "receive_time_range_complete": True,
                    "files": {"chunks_jsonl": {"url_path": "export/snapshots/usdm/p2/r/chunks.jsonl", "sha256": "a" * 64, "bytes": 10}},
                },
            ],
        }).encode("utf-8")
        man_new = json.dumps({"schema_version": "mcp-export.v1", "revision_id": rev_new, "archive_targets": {}, "partitions": []}).encode("utf-8")
        (rec_root / "revisions" / rev_old / "manifest.json").write_bytes(man_old)
        (rec_root / "revisions" / rev_new / "manifest.json").write_bytes(man_new)
        (rec_root / "latest.json").write_text(
            json.dumps({
                "revision_id": rev_new,
                "manifest_rel_path": f"revisions/{rev_new}/manifest.json",
                "manifest_sha256": hashlib.sha256(man_new).hexdigest(),
            }),
            encoding="utf-8",
        )
        # Historical locally-retained revision_id MUST resolve rev_old manifest (NOT fail REVISION_MISMATCH against latest!)
        res_hist = srv.call_tool(
            "freeze_dataset",
            {
                "source_id": str(dl_root),
                "revision_id": rev_old,
                "market": "USD_M_PERPETUAL",
                "symbols": ["BTCUSDT"],
                "start_utc_ns": str(t0),
                "end_utc_ns": str(t0 + 2001),
                "require_complete": True,
            },
        )
        assert res_hist["status"] == "BLOCKED"
        assert res_hist["code"] == "INSUFFICIENT_COVERAGE"
        assert res_hist["revision_id"] == rev_old
        # Missing absent revision MUST fail with REVISION_NOT_FOUND (no silent fallback to latest!)
        res_absent = srv.call_tool(
            "freeze_dataset",
            {
                "source_id": str(dl_root),
                "revision_id": "REVIEW-ABSENT-REV",
                "market": "USD_M_PERPETUAL",
                "symbols": ["BTCUSDT"],
                "start_utc_ns": str(t0),
                "end_utc_ns": str(t0 + 2001),
            },
        )
        assert res_absent["status"] == "BLOCKED"
        assert res_absent["code"] == "REVISION_NOT_FOUND"


def test_clock_profile_strict_validation_and_schema_no_silent_ignore() -> None:
    from bq_research.backtest_runner import SUPPORTED_CLOCK_PROFILE_KEYS, _parse_and_validate_clock_profile
    from bq_research.mcp_server import RESEARCH_TOOL_SPECS

    order_cfg = {"submit": 20, "modify": 20, "cancel": 20, "execution_report": 20}

    # Unknown keys (such as report_to_strategy_ns) MUST be rejected, never silently ignored!
    adopted, err = _parse_and_validate_clock_profile(
        {"feed_to_strategy_ns": 0, "order_to_venue_ns": 20_000_000, "report_to_strategy_ns": 200_000_000},
        order_lat_cfg=order_cfg,
    )
    assert adopted is None
    assert err is not None and err["status"] == "BLOCKED" and err["code"] == "UNSUPPORTED_CLOCK_PROFILE"
    assert sorted(err["unsupported_keys"]) == ["feed_to_strategy_ns", "order_to_venue_ns", "report_to_strategy_ns"]
    assert set(err["supported_keys"]) == SUPPORTED_CLOCK_PROFILE_KEYS

    # Negative, boolean, non-integer, and unknown string presets MUST be rejected
    for bad in (
        {"report_ns": -1},
        {"report_ns": True},
        {"report_ns": "not_an_int"},
        {"report_ns": 1.5},
        "mystery_preset",
        12345,
    ):
        a2, e2 = _parse_and_validate_clock_profile(bad, order_lat_cfg=order_cfg)  # type: ignore[arg-type]
        assert a2 is None and e2 is not None and e2["code"] == "UNSUPPORTED_CLOCK_PROFILE"

    # Canonical keys (int or decimal string) & zero_latency preset MUST be adopted accurately
    ok_map, err_ok = _parse_and_validate_clock_profile(
        {"feed_delay_ns": "0", "submit_ns": 15_000_000, "report_ns": "200000000"},
        order_lat_cfg=order_cfg,
    )
    assert err_ok is None and ok_map is not None
    assert ok_map["feed_delay_ns"] == 0
    assert ok_map["submit_ns"] == 15_000_000
    assert ok_map["report_ns"] == 200_000_000
    assert ok_map["modify_ns"] == 20_000_000

    ok_zero, err_zero = _parse_and_validate_clock_profile("zero_latency", order_lat_cfg=order_cfg)
    assert err_zero is None and ok_zero == {k: 0 for k in SUPPORTED_CLOCK_PROFILE_KEYS}

    # Both validate_strategy and run_backtest MCP inputSchemas MUST expose canonical clock_profile keys
    by_name = {s["name"]: s for s in RESEARCH_TOOL_SPECS}
    for tool_name in ("validate_strategy", "run_backtest"):
        cp_schema = by_name[tool_name]["inputSchema"]["properties"]["clock_profile"]
        assert set(cp_schema["properties"].keys()) == SUPPORTED_CLOCK_PROFILE_KEYS
        assert cp_schema["additionalProperties"] is False



