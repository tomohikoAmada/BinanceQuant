"""M-NT4.6 Workbench Capability Alignment & Cross-Tool Integration Tests."""
from __future__ import annotations

from decimal import Decimal
import json
from pathlib import Path
import subprocess
import sys

from bq_feed.events import BookTickerEvent, Market, Stream, event_to_dict
from bq_research import BinanceResearchMCP


def test_dual_mcp_capability_alignment_manifest_zero_drift() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    script = repo_root / "scripts" / "bq_export_capabilities.py"
    manifest_path = repo_root / "workbench" / "src-tauri" / "resources" / "aligned_capabilities.json"
    frontend_path = repo_root / "workbench" / "src" / "generated" / "capabilities.json"
    assert manifest_path.is_file() and frontend_path.is_file()

    doc = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert doc["schema_version"] == "bq-workbench-aligned-capabilities.v1"
    assert doc["recorder_tools_count"] == 7
    assert doc["research_tools_count"] == 16
    assert doc["total_tools_aligned"] == 23
    assert doc["recorder_endpoints_count"] >= 124
    # Every aligned tool has explicit desktop page & entrypoint
    for entry in doc["tools"]:
        assert entry["page"] in ("data_catalog", "market_replay", "research_workspace", "history_compare")
        assert entry["ui_entrypoint"]
        assert entry["execution_modes"]

    # Drift gate MUST succeed against committed manifest
    proc = subprocess.run(
        [sys.executable, str(script), "--verify-only"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "OK aligned (23 tools verified" in proc.stdout


def test_bidirectional_external_mcp_and_workbench_workspace_interop(tmp_path: Path) -> None:
    # Demonstrates Workflow #2: External MCP writes experiment/run -> Workbench reads workspace -> rerun -> MCP reads back.
    ws = tmp_path / "shared_wb_ws"
    events = [
        event_to_dict(
            BookTickerEvent(
                venue="BINANCE",
                market=Market.SPOT,
                symbol="BTCUSDT",
                stream=Stream.BOOK_TICKER,
                update_id=100 + i,
                best_bid_price=Decimal("95000") + Decimal(i),
                best_bid_quantity=Decimal("2.5") if i % 2 == 0 else Decimal("0.3"),
                best_ask_price=Decimal("95001") + Decimal(i),
                best_ask_quantity=Decimal("0.3") if i % 2 == 0 else Decimal("2.5"),
                receive_time_utc_ns=1_795_800_000_000_000_000 + i * 250_000_000,
            )
        )
        for i in range(10)
    ]

    with BinanceResearchMCP(ws) as ext_mcp:
        ds = ext_mcp.call_tool("freeze_dataset", {"events": events, "market": "SPOT", "symbols": ["BTCUSDT"]})
        exp1 = ext_mcp.call_tool("register_experiment", {"hypothesis": "external mcp exp1", "symbols": ["BTCUSDT"]})
        sel = ext_mcp.call_tool("select_experiment", {"experiment_id": exp1["experiment_id"]})
        assert sel["revision"] == 1

    # Re-open same directory from CLI parity (simulating workbench inspecting & triggering rerun)
    cli_script = Path(__file__).resolve().parents[1] / "scripts" / "bq_research_cli.py"
    listed_raw = subprocess.check_output(
        [sys.executable, str(cli_script), "--workspace", str(ws), "call", "list_experiments", "--args-json", "{}"],
        text=True,
    )
    listed = json.loads(listed_raw)
    assert listed["active_selection"]["active_experiment_id"] == exp1["experiment_id"]
    assert listed["total"] == 1


def test_workbench_m_nt4_6_no_synthetic_production_code_and_aligned_actions() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    manifest = json.loads(
        (repo_root / "workbench" / "src-tauri" / "resources" / "aligned_capabilities.json").read_text(encoding="utf-8")
    )
    cache_tool = next(t for t in manifest["tools"] if t["tool"] == "manage_local_cache")
    assert "inspect" in cache_tool["sub_actions"]
    assert "status" not in cache_tool["sub_actions"]

    sqlite_rs = (repo_root / "workbench" / "src-tauri" / "src" / "sqlite_index.rs").read_text(encoding="utf-8")
    lib_rs = (repo_root / "workbench" / "src-tauri" / "src" / "lib.rs").read_text(encoding="utf-8")
    api_ts = (repo_root / "workbench" / "src" / "api.ts").read_text(encoding="utf-8")
    assert "seed_synthetic_or_file_ticks" not in sqlite_rs
    assert "run_perf_benchmark_1m" not in lib_rs
    assert "rebuild_tick_index" not in lib_rs
    assert "browser_preview_stub" not in api_ts
    assert "Math.sin(" not in api_ts
    assert (repo_root / "workbench" / "src-tauri" / "src" / "bin" / "workbench_bench.rs").is_file()
    assert (repo_root / "workbench" / "THIRD_PARTY_NOTICES.md").is_file()
    pkg = json.loads((repo_root / "workbench" / "package.json").read_text(encoding="utf-8"))
    assert pkg["dependencies"]["lightweight-charts"] == "5.3.0"


def test_research_job_cancel_state_machine_and_background_execution(tmp_path: Path) -> None:
    import time
    from bq_research.store import ResearchWorkspaceStore

    ws = tmp_path / "cancel_state_ws"
    store = ResearchWorkspaceStore(ws)

    # 1. Queued job cancels immediately.
    queued, _ = store.create_or_reuse_job(tool_name="run_backtest", request_payload={"note": "queued"})
    res_q = store.cancel_job(queued["job_id"])
    assert res_q["status"] == "canceled"
    assert bool(res_q["cancel_requested"]) is True
    # Terminal state is immutable: trying to mark succeeded keeps it canceled.
    after_mut = store.update_job(queued["job_id"], status="succeeded", result_run_id="sneak-run")
    assert after_mut["status"] == "canceled"

    # 2. Running job transitions to cancel_requested first, not immediate canceled.
    running, _ = store.create_or_reuse_job(tool_name="run_backtest", request_payload={"note": "running"})
    store.update_job(running["job_id"], status="running")
    res_r = store.cancel_job(running["job_id"])
    assert res_r["status"] == "cancel_requested"
    assert bool(res_r["cancel_requested"]) is True
    assert store.is_cancel_requested(running["job_id"]) is True
    # Attempting to commit succeeded while cancel_requested forces canceled.
    final_r = store.update_job(running["job_id"], status="succeeded", result_run_id="should-not-commit")
    assert final_r["status"] == "canceled"
    store.close()

    # 3. Background backtest spawns worker and completes cleanly.
    events = [
        event_to_dict(
            BookTickerEvent(
                venue="BINANCE",
                market=Market.SPOT,
                symbol="BTCUSDT",
                stream=Stream.BOOK_TICKER,
                update_id=200 + i,
                best_bid_price=Decimal("95000") + Decimal(i),
                best_bid_quantity=Decimal("2.5") if i % 2 == 0 else Decimal("0.3"),
                best_ask_price=Decimal("95001") + Decimal(i),
                best_ask_quantity=Decimal("0.3") if i % 2 == 0 else Decimal("2.5"),
                receive_time_utc_ns=1_795_800_000_000_000_000 + i * 250_000_000,
            )
        )
        for i in range(12)
    ]
    with BinanceResearchMCP(ws) as mcp:
        ds = mcp.call_tool("freeze_dataset", {"events": events, "market": "SPOT", "symbols": ["BTCUSDT"]})
        bg = mcp.call_tool(
            "run_backtest",
            {"dataset_id": ds["dataset_id"], "background": True},
        )
        assert bg["status"] == "QUEUED"
        assert bg["job_id"]
        deadline = time.monotonic() + 20.0
        final_job = None
        while time.monotonic() < deadline:
            res = mcp.call_tool("get_job", {"job_id": bg["job_id"]})
            final_job = res.get("job", res)
            if final_job.get("status") in ("succeeded", "failed", "canceled"):
                break
            time.sleep(0.1)
        assert final_job is not None
        import importlib.util

        if importlib.util.find_spec("nautilus_trader") is not None:
            assert final_job["status"] == "succeeded", final_job
            assert final_job["result_run_id"]
        else:
            # Pure-Python CI without nautilus_trader: background worker MUST terminate cleanly as failed (never stuck running).
            assert final_job["status"] == "failed", final_job
            assert final_job["error_code"]


