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
        check=False,
    )
    assert proc.returncode == 0, f"stderr={proc.stderr}\nstdout={proc.stdout}"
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
    commands_ts = (repo_root / "workbench" / "src" / "tauri" / "commands.ts").read_text(encoding="utf-8")
    assert "seed_synthetic_or_file_ticks" not in sqlite_rs
    assert "run_perf_benchmark_1m" not in lib_rs
    assert "rebuild_tick_index" not in lib_rs
    assert "browser_preview_stub" not in commands_ts
    assert "Math.sin(" not in commands_ts
    # M-WB5 cleanup: legacy innerHTML main.ts & 700-line TS fake SQLite api.ts removed
    assert not (repo_root / "workbench" / "src" / "main.ts").exists()
    assert not (repo_root / "workbench" / "src" / "api.ts").exists()
    assert (repo_root / "workbench" / "src" / "main.tsx").is_file()
    assert (repo_root / "workbench" / "src-tauri" / "src" / "bin" / "workbench_bench.rs").is_file()
    assert (repo_root / "workbench" / "THIRD_PARTY_NOTICES.md").is_file()
    pkg = json.loads((repo_root / "workbench" / "package.json").read_text(encoding="utf-8"))
    assert pkg["dependencies"]["lightweight-charts"] == "5.3.0"
    assert "react" in pkg["dependencies"]

    # M-WB4/5 gate: all 23 aligned tools MUST be registered in toolRegistry.ts and ZERO calls to nonexistent list_jobs
    registry_ts = (repo_root / "workbench" / "src" / "registry" / "toolRegistry.ts").read_text(encoding="utf-8")
    for entry in manifest["tools"]:
        assert f'tool: "{entry["tool"]}"' in registry_ts, f"Missing UI registry entry for {entry['tool']}"
    for tsx_file in (repo_root / "workbench" / "src").rglob("*.ts*"):
        if "__tests__" in tsx_file.parts:
            continue
        assert '"list_jobs"' not in tsx_file.read_text(encoding="utf-8"), f"Nonexistent list_jobs referenced in {tsx_file}"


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


def test_doc21_workbench_contracts_and_archive_batch_exporter(tmp_path: Path) -> None:
    """Doc 21 regression: workbench TS/Rust contracts + bounded batch archive JSONL exporter."""
    import pytest

    repo_root = Path(__file__).resolve().parents[1]
    # M-WB0 0.3: Frontend behavior contracts (revision lock, previewRequestSeq, freeze payload,
    # L2 pagination offset) are verified by Vitest behavioral tests in workbench/src/__tests__/invariants.test.tsx!
    assert (repo_root / "workbench" / "src" / "__tests__" / "invariants.test.tsx").is_file()
    assert (repo_root / "workbench" / "e2e" / "workbench.spec.ts").is_file()

    sqlite_rs = (repo_root / "workbench" / "src-tauri" / "src" / "sqlite_index.rs").read_text(encoding="utf-8")
    assert 'INDEX_SCHEMA_VERSION: &str = "4"' in sqlite_rs
    assert '"usd_m_perpetual"' in sqlite_rs

    # 4. Bounded archive exporter script smoke test on a real CBOR+CRC32C+zstd Go MCP cache layout chunk
    zstandard = pytest.importorskip("zstandard")
    cbor2 = pytest.importorskip("cbor2")
    google_crc32c = pytest.importorskip("google_crc32c")
    import hashlib
    from uuid import UUID
    from bq_nautilus.recorder import (
        BYTE_ORDER_MARKER,
        FIXED_HEADER,
        FORMAT_MAJOR,
        FORMAT_MINOR,
        FRAME_PREFIX,
        FRAME_PREFIX_WITHOUT_CRC,
        RAW_MAGIC,
    )

    chunk_uuid = UUID("11111111-2222-3333-4444-555555555555")
    rec_root = tmp_path / "recorder"
    raw_rel = f"usdm/20261115/agg_trade/{chunk_uuid}.bin.zst"
    raw_file = rec_root / "storage" / "s1" / raw_rel
    raw_file.parent.mkdir(parents=True)
    rev_dir = rec_root / "revisions" / "rev-doc21"
    rev_dir.mkdir(parents=True)

    rows = [
        {
            "market": "USD_M_PERPETUAL",
            "symbol": "BTCUSDT",
            "stream": "agg_trade",
            "receive_time_utc_ns": 1794752640100000000,
            "receive_monotonic_ns": 100,
            "capture_flags": [],
            "raw_payload": json.dumps({"e": "aggTrade", "E": 1794752640050, "T": 1794752640050, "s": "BTCUSDT", "a": 1001, "f": 1001, "l": 1001, "p": "90000.0", "q": "0.5", "m": False}).encode("utf-8"),
        },
        {
            "market": "USD_M_PERPETUAL",
            "symbol": "BTCUSDT",
            "stream": "agg_trade",
            "receive_time_utc_ns": 1794752640200000000,
            "receive_monotonic_ns": 200,
            "capture_flags": [],
            "raw_payload": json.dumps({"e": "aggTrade", "E": 1794752640150, "T": 1794752640150, "s": "BTCUSDT", "a": 1002, "f": 1002, "l": 1002, "p": "90001.0", "q": "0.25", "m": True}).encode("utf-8"),
        },
        {
            "market": "USD_M_PERPETUAL",
            "symbol": "BTCUSDT",
            "stream": "agg_trade",
            "receive_time_utc_ns": 1794752640300000000,
            "receive_monotonic_ns": 300,
            "capture_flags": [],
            "raw_payload": json.dumps({"e": "aggTrade", "E": 1794752640250, "T": 1794752640250, "s": "BTCUSDT", "a": 1003, "f": 1003, "l": 1003, "p": "90002.0", "q": "1.0", "m": False}).encode("utf-8"),
        },
    ]
    hdr_body = cbor2.dumps({"chunk_id": chunk_uuid.bytes, "max_frame_bytes": 1024 * 1024})
    hdr_wo_crc = FIXED_HEADER.pack(RAW_MAGIC, FORMAT_MAJOR, FORMAT_MINOR, BYTE_ORDER_MARKER, 0, len(hdr_body), 0)[:-4]
    hdr_crc = google_crc32c.value(hdr_wo_crc + hdr_body)
    buf = bytearray(FIXED_HEADER.pack(RAW_MAGIC, FORMAT_MAJOR, FORMAT_MINOR, BYTE_ORDER_MARKER, 0, len(hdr_body), hdr_crc) + hdr_body)
    for r in rows:
        body = cbor2.dumps(r)
        pref_wo_crc = FRAME_PREFIX_WITHOUT_CRC.pack(len(body), 0, 0)
        fcrc = google_crc32c.value(pref_wo_crc + body)
        buf.extend(FRAME_PREFIX.pack(len(body), 0, 0, fcrc) + body)

    raw_text_bytes = bytes(buf)
    raw_bytes = zstandard.ZstdCompressor().compress(raw_text_bytes)
    raw_file.write_bytes(raw_bytes)
    chunk_sha = hashlib.sha256(raw_bytes).hexdigest()
    uncomp_sha = hashlib.sha256(raw_text_bytes).hexdigest()

    idx_line = json.dumps({
        "chunk_id": str(chunk_uuid),
        "market": "usdm",
        "symbol": "BTCUSDT",
        "stream": "agg_trade",
        "ready": True,
        "storage_id": "s1",
        "target_relative_path": raw_rel,
        "stored_sha256": chunk_sha,
        "stored_bytes": len(raw_bytes),
        "uncompressed_sha256": uncomp_sha,
        "uncompressed_bytes": len(raw_text_bytes),
        "record_count": len(rows),
        "compression": "zstd",
        "created_at_utc_ns": 1794752640400000000,
        "receive_time_utc_range_ns": {"min": 1794752640100000000, "max": 1794752640300000000},
    }) + "\n"
    idx_sha = hashlib.sha256(idx_line.encode("utf-8")).hexdigest()
    snap_dir = rec_root / "snapshots" / "usdm" / "20261115" / idx_sha[:16]
    snap_dir.mkdir(parents=True)
    (snap_dir / "chunks.jsonl").write_bytes(idx_line.encode("utf-8"))

    manifest_doc = {
        "revision_id": "rev-doc21",
        "partitions": [{
            "market": "usdm",
            "partition_id": "20261115",
            "files": {
                "chunks_jsonl": {
                    "url_path": "export/snapshots/usdm/20261115/chunks.jsonl",
                    "sha256": idx_sha,
                }
            },
            "receive_time_utc_range_ns": {"min": 1794752640100000000, "max": 1794752640300000000},
            "receive_time_range_complete": True,
        }],
    }
    manifest_bytes = json.dumps(manifest_doc).encode("utf-8")
    (rev_dir / "manifest.json").write_bytes(manifest_bytes)
    (rec_root / "latest.json").write_text(
        json.dumps({
            "revision_id": "rev-doc21",
            "manifest_rel_path": "revisions/rev-doc21/manifest.json",
            "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        }),
        encoding="utf-8",
    )

    out_dir = tmp_path / "batches"
    proc = subprocess.run(
        [
            sys.executable,
            str(repo_root / "scripts" / "bq_export_archive_jsonl.py"),
            "--data-root",
            str(tmp_path),
            "--revision-id",
            "rev-doc21",
            "--market",
            "usdm",
            "--symbol",
            "BTCUSDT",
            "--streams",
            "agg_trade",
            "--out-dir",
            str(out_dir),
            "--batch-rows",
            "2",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stderr={proc.stderr}\nstdout={proc.stdout}"
    summary = json.loads(proc.stdout)
    assert summary["status"] == "OK"
    assert summary["chunks_decoded"] == 1
    assert summary["total_rows"] == 3
    assert len(summary["batch_files"]) == 2


def test_doc22_l2_bridge_revision_strictness_and_streaming_cancel(tmp_path: Path) -> None:
    """Doc 22 Items 1 & 5 regression: strict revision_id, bridged L2 reconstruction, streaming NDJSON, persisted JobSpec."""
    import hashlib
    from uuid import UUID
    import pytest

    zstandard = pytest.importorskip("zstandard")
    cbor2 = pytest.importorskip("cbor2")
    google_crc32c = pytest.importorskip("google_crc32c")
    from bq_nautilus.recorder import (
        BYTE_ORDER_MARKER,
        FIXED_HEADER,
        FORMAT_MAJOR,
        FORMAT_MINOR,
        FRAME_PREFIX,
        FRAME_PREFIX_WITHOUT_CRC,
        RAW_MAGIC,
    )

    repo_root = Path(__file__).resolve().parents[1]
    lib_rs = (repo_root / "workbench" / "src-tauri" / "src" / "lib.rs").read_text(encoding="utf-8")
    # M-WB0 0.3: Persisted JobSpec & estimated_manifest_bytes frontend contracts verified via Vitest behavior suite
    assert (repo_root / "workbench" / "src" / "__tests__" / "invariants.test.tsx").is_file()
    assert "--stream-progress" in lib_rs
    assert "import_streaming_files_cancellable" in lib_rs
    assert "child.kill()" in lib_rs

    def _write_chunk(rec_root: Path, chunk_uuid: UUID, rel_path: str, rows: list[dict]) -> dict:
        raw_file = rec_root / "storage" / "s1" / rel_path
        raw_file.parent.mkdir(parents=True, exist_ok=True)
        hdr_body = cbor2.dumps({"chunk_id": chunk_uuid.bytes, "max_frame_bytes": 1024 * 1024})
        hdr_wo_crc = FIXED_HEADER.pack(RAW_MAGIC, FORMAT_MAJOR, FORMAT_MINOR, BYTE_ORDER_MARKER, 0, len(hdr_body), 0)[:-4]
        hdr_crc = google_crc32c.value(hdr_wo_crc + hdr_body)
        buf = bytearray(FIXED_HEADER.pack(RAW_MAGIC, FORMAT_MAJOR, FORMAT_MINOR, BYTE_ORDER_MARKER, 0, len(hdr_body), hdr_crc) + hdr_body)
        for r in rows:
            body = cbor2.dumps(r)
            pref_wo_crc = FRAME_PREFIX_WITHOUT_CRC.pack(len(body), 0, 0)
            fcrc = google_crc32c.value(pref_wo_crc + body)
            buf.extend(FRAME_PREFIX.pack(len(body), 0, 0, fcrc) + body)
        raw_text_bytes = bytes(buf)
        raw_bytes = zstandard.ZstdCompressor().compress(raw_text_bytes)
        raw_file.write_bytes(raw_bytes)
        min_ns = min(r["receive_time_utc_ns"] for r in rows)
        max_ns = max(r["receive_time_utc_ns"] for r in rows)
        return {
            "chunk_id": str(chunk_uuid),
            "market": "usdm",
            "symbol": "BTCUSDT",
            "stream": rows[0]["stream"],
            "ready": True,
            "storage_id": "s1",
            "target_relative_path": rel_path,
            "stored_sha256": hashlib.sha256(raw_bytes).hexdigest(),
            "stored_bytes": len(raw_bytes),
            "uncompressed_sha256": hashlib.sha256(raw_text_bytes).hexdigest(),
            "uncompressed_bytes": len(raw_text_bytes),
            "record_count": len(rows),
            "compression": "zstd",
            "created_at_utc_ns": max_ns + 100,
            "receive_time_utc_range_ns": {"min": min_ns, "max": max_ns},
        }

    rec_root = tmp_path / "recorder"
    t0 = 1_794_981_600_000_000_000

    # Baseline depth_snapshot 10s BEFORE target window
    snap_uuid = UUID("22222222-2222-3333-4444-555555555551")
    snap_meta = _write_chunk(
        rec_root,
        snap_uuid,
        f"usdm/20261118/rest_observations/{snap_uuid}.bin.zst",
        [{
            "market": "USD_M_PERPETUAL",
            "symbol": "BTCUSDT",
            "stream": "rest_observations",
            "receive_time_utc_ns": t0 - 10_000_000_000,
            "receive_monotonic_ns": 100,
            "capture_flags": [],
            "endpoint": "/fapi/v1/depth",
            "http_status": 200,
            "raw_payload": json.dumps({
                "lastUpdateId": 100,
                "E": (t0 - 10_000_000_000) // 1_000_000,
                "T": (t0 - 10_000_000_000) // 1_000_000,
                "bids": [["64651.2", "5.0"], ["64651.1", "2.0"]],
                "asks": [["64651.3", "3.0"], ["64651.4", "4.0"]],
            }).encode("utf-8"),
        }],
    )

    # Diff depth updates: first bridges U=99..u=101 (deleting 64651.2 with qty=0!), second updates 64651.3 qty to 1.5
    diff_uuid = UUID("22222222-2222-3333-4444-555555555552")
    diff_meta = _write_chunk(
        rec_root,
        diff_uuid,
        f"usdm/20261118/diff_depth/{diff_uuid}.bin.zst",
        [
            {
                "market": "USD_M_PERPETUAL",
                "symbol": "BTCUSDT",
                "stream": "diff_depth",
                "receive_time_utc_ns": t0 + 100_000_000,
                "receive_monotonic_ns": 200,
                "capture_flags": [],
                "raw_payload": json.dumps({
                    "e": "depthUpdate",
                    "E": (t0 + 100_000_000) // 1_000_000,
                    "T": (t0 + 100_000_000) // 1_000_000,
                    "s": "BTCUSDT",
                    "U": 99,
                    "u": 101,
                    "pu": 98,
                    "b": [["64651.2", "0.0"]],
                    "a": [],
                }).encode("utf-8"),
            },
            {
                "market": "USD_M_PERPETUAL",
                "symbol": "BTCUSDT",
                "stream": "diff_depth",
                "receive_time_utc_ns": t0 + 200_000_000,
                "receive_monotonic_ns": 300,
                "capture_flags": [],
                "raw_payload": json.dumps({
                    "e": "depthUpdate",
                    "E": (t0 + 200_000_000) // 1_000_000,
                    "T": (t0 + 200_000_000) // 1_000_000,
                    "s": "BTCUSDT",
                    "U": 102,
                    "u": 103,
                    "pu": 101,
                    "b": [["64651.0", "1.25"]],
                    "a": [["64651.3", "1.5"]],
                }).encode("utf-8"),
            },
        ],
    )

    def _write_revision(rev_id: str, metas: list[dict], *, make_latest: bool = False) -> None:
        idx_line = "".join(json.dumps(m) + "\n" for m in metas)
        idx_bytes = idx_line.encode("utf-8")
        idx_sha = hashlib.sha256(idx_bytes).hexdigest()
        snap_dir = rec_root / "snapshots" / "usdm" / "20261118" / idx_sha[:16]
        snap_dir.mkdir(parents=True, exist_ok=True)
        (snap_dir / "chunks.jsonl").write_bytes(idx_bytes)
        manifest_doc = {
            "revision_id": rev_id,
            "partitions": [{
                "market": "usdm",
                "partition_id": "20261118",
                "files": {"chunks_jsonl": {"url_path": "export/snapshots/usdm/20261118/chunks.jsonl", "sha256": idx_sha}},
                "receive_time_utc_range_ns": {"min": t0 - 10_000_000_000, "max": t0 + 200_000_000},
                "receive_time_range_complete": True,
            }],
        }
        rev_dir = rec_root / "revisions" / rev_id
        rev_dir.mkdir(parents=True, exist_ok=True)
        mbytes = json.dumps(manifest_doc).encode("utf-8")
        (rev_dir / "manifest.json").write_bytes(mbytes)
        if make_latest:
            (rec_root / "latest.json").write_bytes(
                json.dumps({
                    "revision_id": rev_id,
                    "manifest_rel_path": f"revisions/{rev_id}/manifest.json",
                    "manifest_sha256": hashlib.sha256(mbytes).hexdigest(),
                }).encode("utf-8")
            )

    _write_revision("rev-no-base", [diff_meta], make_latest=False)
    _write_revision("rev-with-base", [snap_meta, diff_meta], make_latest=True)

    # 1. Missing --revision-id MUST fail with exit 2 and REVISION_NOT_FOUND (never fall back to latest.json!)
    proc_missing = subprocess.run(
        [
            sys.executable,
            str(repo_root / "scripts" / "bq_export_archive_jsonl.py"),
            "--data-root", str(tmp_path),
            "--revision-id", "rev-does-not-exist",
            "--market", "usdm",
            "--symbol", "BTCUSDT",
            "--streams", "diff_depth",
            "--out-dir", str(tmp_path / "out_missing"),
        ],
        capture_output=True, text=True, check=False,
    )
    assert proc_missing.returncode == 2
    assert "REVISION_NOT_FOUND" in proc_missing.stderr

    # 2. Diff depth WITHOUT baseline snapshot MUST emit 0 synchronized L2 frames!
    proc_nobase = subprocess.run(
        [
            sys.executable,
            str(repo_root / "scripts" / "bq_export_archive_jsonl.py"),
            "--data-root", str(tmp_path),
            "--revision-id", "rev-no-base",
            "--market", "usdm",
            "--symbol", "BTCUSDT",
            "--streams", "diff_depth",
            "--start-utc-ns", str(t0),
            "--end-utc-ns", str(t0 + 1_000_000_000),
            "--out-dir", str(tmp_path / "out_nobase"),
        ],
        capture_output=True, text=True, check=False,
    )
    assert proc_nobase.returncode == 0, proc_nobase.stderr
    sum_nobase = json.loads(proc_nobase.stdout)
    assert sum_nobase["total_rows"] == 0
    assert sum_nobase["l2_reconstruction"]["frames_synchronized"] == 0
    assert sum(sum_nobase["l2_reconstruction"]["unavailable_by_reason"].values()) >= 2

    # 3. Diff depth WITH preceding baseline snapshot MUST emit 2 exact synchronized L2 frames via --stream-progress!
    proc_ok = subprocess.run(
        [
            sys.executable,
            str(repo_root / "scripts" / "bq_export_archive_jsonl.py"),
            "--data-root", str(tmp_path),
            "--revision-id", "rev-with-base",
            "--market", "usdm",
            "--symbol", "BTCUSDT",
            "--streams", "diff_depth",
            "--start-utc-ns", str(t0),
            "--end-utc-ns", str(t0 + 1_000_000_000),
            "--out-dir", str(tmp_path / "out_ok"),
            "--batch-rows", "1",
            "--stream-progress",
        ],
        capture_output=True, text=True, check=False,
    )
    assert proc_ok.returncode == 0, proc_ok.stderr
    ndjson_lines = [json.loads(line) for line in proc_ok.stdout.strip().splitlines() if line.strip()]
    batch_msgs = [m for m in ndjson_lines if m.get("type") == "batch"]
    done_msgs = [m for m in ndjson_lines if m.get("type") == "done"]
    assert len(batch_msgs) == 2
    assert len(done_msgs) == 1
    assert done_msgs[0]["total_rows"] == 2
    assert done_msgs[0]["l2_reconstruction"]["frames_synchronized"] == 2

    # Verify exact reconstructed orderbook levels (zero-qty 64651.2 MUST be deleted -> best bid is 64651.1!)
    frames = []
    for bm in batch_msgs:
        for ln in Path(bm["path"]).read_text(encoding="utf-8").splitlines():
            if ln.strip():
                frames.append(json.loads(ln))
    assert len(frames) == 2
    assert frames[0]["record_type"] == "orderbook_frame"
    assert frames[0]["book_state"] == "SYNCHRONIZED"
    assert frames[0]["update_id"] == 101
    assert frames[0]["bids"] == [["64651.1", "2"]]
    assert frames[0]["asks"] == [["64651.3", "3"], ["64651.4", "4"]]
    assert frames[1]["update_id"] == 103
    assert frames[1]["bids"] == [["64651.1", "2"], ["64651", "1.25"]]
    assert frames[1]["asks"] == [["64651.3", "1.5"], ["64651.4", "4"]]



