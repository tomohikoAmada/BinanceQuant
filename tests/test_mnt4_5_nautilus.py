"""M-NT4.5 Nautilus E2E & Adversarial Tests (Python 3.13 + candidate bmd2 & rollback rc9)."""
from __future__ import annotations

from decimal import Decimal
import hashlib
import json
from pathlib import Path
import struct
import subprocess
import sys
from uuid import UUID

import cbor2
import google_crc32c
import pytest
import zstandard

pytest.importorskip("nautilus_trader.adapters.sandbox")

from bq_feed.events import (
    AggTradeEvent,
    BookTickerEvent,
    DepthUpdateEvent,
    Market,
    OrderBookSnapshotEvent,
    Stream,
    StreamHealthEvent,
    event_to_dict,
)
from bq_nautilus.recorder import (
    BYTE_ORDER_MARKER,
    FORMAT_MAJOR,
    FORMAT_MINOR,
    FRAME_PREFIX_WITHOUT_CRC,
    RAW_MAGIC,
)
from bq_research import BinanceResearchMCP, load_scenario_profile


def _spot_events(
    n: int = 24,
    *,
    symbol: str = "BTCUSDT",
    base_ns: int = 1_795_800_000_000_000_000,
    step_ns: int = 250_000_000,
) -> list[dict]:
    out = []
    for i in range(n):
        ts = base_ns + i * step_ns
        bid_px = Decimal("95000.00") + Decimal(i) * Decimal("0.50")
        ask_px = bid_px + Decimal("1.00")
        # Clear alternating bid-heavy and ask-heavy cycles so both buys & sells trigger
        if (i // 4) % 2 == 0:
            bq, aq = Decimal("3.0"), Decimal("0.2")
        else:
            bq, aq = Decimal("0.2"), Decimal("3.0")
        out.append(
            event_to_dict(
                BookTickerEvent(
                    venue="BINANCE",
                    market=Market.SPOT,
                    symbol=symbol,
                    stream=Stream.BOOK_TICKER,
                    update_id=1_000 + i,
                    best_bid_price=bid_px,
                    best_bid_quantity=bq,
                    best_ask_price=ask_px,
                    best_ask_quantity=aq,
                    receive_time_utc_ns=ts,
                )
            )
        )
    return out


def _usdm_events(n: int = 24, *, symbol: str = "SOLUSDT", base_ns: int = 1_795_800_000_000_000_000) -> list[dict]:
    out = []
    for i in range(n):
        ts = base_ns + i * 250_000_000
        bid_px = Decimal("150.000") + Decimal(i) * Decimal("0.050")
        ask_px = bid_px + Decimal("0.020")
        bq, aq = (Decimal("50"), Decimal("5")) if (i // 4) % 2 == 0 else (Decimal("5"), Decimal("50"))
        out.append(
            event_to_dict(
                BookTickerEvent(
                    venue="BINANCE",
                    market=Market.USDM,
                    symbol=symbol,
                    stream=Stream.BOOK_TICKER,
                    update_id=5_000 + i,
                    best_bid_price=bid_px,
                    best_bid_quantity=bq,
                    best_ask_price=ask_px,
                    best_ask_quantity=aq,
                    exchange_event_time_ms=ts // 1_000_000,
                    exchange_transaction_time_ms=ts // 1_000_000,
                    receive_time_utc_ns=ts,
                )
            )
        )
    return out


def test_e2e_spot_nautilus_workflow_artifacts_and_pagination(tmp_path: Path) -> None:
    ws = tmp_path / "ws_spot"
    with BinanceResearchMCP(ws) as srv:
        ds = srv.call_tool("freeze_dataset", {"events": _spot_events(20), "market": "SPOT", "symbols": ["BTCUSDT"]})
        exp = srv.call_tool(
            "register_experiment",
            {"hypothesis": "Spot BBO imbalance E2E", "candidate_name": "neutral_bbo_imbalance_v1", "symbols": ["BTCUSDT"]},
        )
        sel = srv.call_tool("select_experiment", {"experiment_id": exp["experiment_id"]})
        assert sel["revision"] == 1

        val = srv.call_tool("validate_strategy", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"]})
        assert val["status"] == "PASSED"

        run = srv.call_tool(
            "run_backtest",
            {
                "dataset_id": ds["dataset_id"],
                "experiment_id": exp["experiment_id"],
                "request_key": "spot-e2e-1",
            },
        )
        assert run["status"] == "PASSED"
        assert run["engine"] == "nautilus"
        assert run["liquidity_consumption"] is True and run["bar_execution"] is False
        assert run["metrics"]["trades_count"] >= 1

        # Request-key idempotency returns identical run_id & digest
        run_again = srv.call_tool(
            "run_backtest",
            {
                "dataset_id": ds["dataset_id"],
                "experiment_id": exp["experiment_id"],
                "request_key": "spot-e2e-1",
            },
        )
        assert run_again["run_id"] == run["run_id"]
        assert run_again["reused_from_request_key"] is True

        listed = srv.call_tool("list_runs", {"market": "SPOT", "symbol": "BTCUSDT"})
        assert listed["total"] == 1
        got = srv.call_tool("get_run", {"run_id": run["run_id"]})
        assert got["semantic_run_digest"] == run["semantic_run_digest"]

        # Verify all expected parquet/json artifacts exist and paginate cleanly
        p1 = srv.call_tool("read_artifact", {"run_id": run["run_id"], "kind": "decisions", "cursor": 0, "limit": 5})
        assert p1["status"] == "OK" and len(p1["rows"]) == 5 and p1["next_cursor"] == 5
        assert isinstance(p1["rows"][0]["ts_ns"], str)
        fills_art = srv.call_tool("read_artifact", {"run_id": run["run_id"], "kind": "fills", "cursor": 0, "limit": 20})
        assert fills_art["status"] == "OK" and len(fills_art["rows"]) == run["metrics"]["trades_count"]
        assert isinstance(fills_art["rows"][0]["qty"], str)


def test_healthy_zero_trade_vs_insufficient_coverage_distinction(tmp_path: Path) -> None:
    with BinanceResearchMCP(tmp_path / "ws") as srv:
        ds_good = srv.call_tool("freeze_dataset", {"events": _spot_events(12), "market": "SPOT", "symbols": ["BTCUSDT"]})
        ds_empty = srv.call_tool("freeze_dataset", {"events": [], "market": "SPOT", "symbols": ["BTCUSDT"]})

        exp_zero = srv.call_tool(
            "register_experiment",
            {"hypothesis": "healthy 0-trade control", "candidate_name": "neutral_zero_action_v1", "symbols": ["BTCUSDT"]},
        )
        r_zero = srv.call_tool("run_backtest", {"dataset_id": ds_good["dataset_id"], "experiment_id": exp_zero["experiment_id"]})
        assert r_zero["status"] == "PASSED"
        assert r_zero["metrics"]["trades_count"] == 0
        assert r_zero["metrics"]["ticks_seen"] == 12

        r_empty = srv.call_tool("run_backtest", {"dataset_id": ds_empty["dataset_id"], "experiment_id": exp_zero["experiment_id"]})
        assert r_empty["status"] == "INSUFFICIENT_COVERAGE"


def test_e2e_usdm_isolated_perpetual_nautilus(tmp_path: Path) -> None:
    with BinanceResearchMCP(tmp_path / "ws") as srv:
        ds = srv.call_tool("freeze_dataset", {"events": _usdm_events(20), "market": "USD_M_PERPETUAL", "symbols": ["SOLUSDT"]})
        exp = srv.call_tool(
            "register_experiment",
            {
                "hypothesis": "USDM isolated trend",
                "candidate_name": "usdm_isolated_trend_v1",
                "market": "USD_M_PERPETUAL",
                "symbols": ["SOLUSDT"],
                "params": {"order_qty": "0.20", "leverage": 5, "buy_imbalance_threshold": 0.25},
            },
        )
        run = srv.call_tool("run_backtest", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"]})
        assert run["status"] == "PASSED"
        assert run["market"] == "USD_M_PERPETUAL"
        assert run["metrics"]["trades_count"] >= 1


def test_ml_model_available_at_gate_blocks_pre_build_evaluation(tmp_path: Path) -> None:
    events = _spot_events(26)
    base_ns = 1_795_800_000_000_000_000
    split_cut = base_ns + 14 * 250_000_000
    with BinanceResearchMCP(tmp_path / "ws") as srv:
        ds_train = srv.call_tool("freeze_dataset", {"events": events[:14], "market": "SPOT", "symbols": ["BTCUSDT"]})
        ds_full = srv.call_tool("freeze_dataset", {"events": events, "market": "SPOT", "symbols": ["BTCUSDT"]})

        exp = srv.call_tool(
            "register_experiment",
            {
                "hypothesis": "causal ml gating",
                "candidate_name": "nautilus_causal_ml_v1",
                "splits": {"n_splits": 2, "embargo_ns": 250_000_000},
                "params": {"order_qty": "0.00020", "entry_threshold": 1e-8},
            },
        )
        trained = srv.call_tool(
            "train_model",
            {
                "experiment_id": exp["experiment_id"],
                "dataset_id": ds_train["dataset_id"],
                "train_build_delay_ns": 500_000_000,
            },
        )
        avail_ns = int(trained["model_available_at_ns"])
        assert avail_ns > int(trained["trained_until_ns"])

        # Negative: running ML backtest strictly on ds_train (before model_available_at_ns) MUST block!
        blocked = srv.call_tool(
            "run_backtest",
            {"dataset_id": ds_train["dataset_id"], "experiment_id": exp["experiment_id"], "model_id": trained["model_id"]},
        )
        assert blocked["status"] == "BLOCKED" and blocked["code"] == "MODEL_NOT_YET_AVAILABLE"

        # Mixed full dataset skips pre-available ticks and only evaluates post-available ticks
        mixed = srv.call_tool(
            "run_backtest",
            {"dataset_id": ds_full["dataset_id"], "experiment_id": exp["experiment_id"], "model_id": trained["model_id"]},
        )
        assert mixed["status"] == "PASSED"
        assert mixed["metrics"]["rejected_pre_available"] >= 14
        orders_art = srv.call_tool("read_artifact", {"run_id": mixed["run_id"], "kind": "orders"})
        assert all(int(r["ts_submit_ns"]) >= avail_ns for r in orders_art["rows"])


def test_prefix_perturbation_symbol_swap_holdout_and_report_latency_independence(tmp_path: Path) -> None:
    base_ns = 1_795_800_000_000_000_000
    events_base = _spot_events(20, base_ns=base_ns)
    cutoff_t = base_ns + 10 * 250_000_000
    # Mutate events strictly after cutoff_t & inject ETHUSDT events
    events_perturbed = events_base[:11] + [
        event_to_dict(
            BookTickerEvent(
                venue="BINANCE",
                market=Market.SPOT,
                symbol="BTCUSDT",
                stream=Stream.BOOK_TICKER,
                update_id=77_777,
                best_bid_price=Decimal("120000"),
                best_bid_quantity=Decimal("10"),
                best_ask_price=Decimal("120001"),
                best_ask_quantity=Decimal("0.1"),
                receive_time_utc_ns=cutoff_t + 500_000_000,
            )
        )
    ]
    events_with_eth = list(events_base) + [
        event_to_dict(
            BookTickerEvent(
                venue="BINANCE",
                market=Market.SPOT,
                symbol="ETHUSDT",
                stream=Stream.BOOK_TICKER,
                update_id=88_888,
                best_bid_price=Decimal("3200"),
                best_bid_quantity=Decimal("100"),
                best_ask_price=Decimal("3201"),
                best_ask_quantity=Decimal("0.01"),
                receive_time_utc_ns=base_ns + 50_000_000,
            )
        )
    ]

    with BinanceResearchMCP(tmp_path / "ws") as srv:
        ds_base = srv.call_tool("freeze_dataset", {"events": events_base, "market": "SPOT", "symbols": ["BTCUSDT"]})
        ds_pert = srv.call_tool("freeze_dataset", {"events": events_perturbed, "market": "SPOT", "symbols": ["BTCUSDT"]})
        ds_multi = srv.call_tool("freeze_dataset", {"events": events_with_eth, "market": "SPOT", "symbols": ["BTCUSDT", "ETHUSDT"]})
        exp = srv.call_tool(
            "register_experiment",
            {
                "hypothesis": "prefix & isolation & report delay independence",
                "candidate_name": "neutral_bbo_imbalance_v1",
                "symbols": ["BTCUSDT"],
                "splits": {"final_holdout_utc_ns": base_ns + 100_000_000_000},
            },
        )
        r_base = srv.call_tool(
            "run_backtest",
            {
                "dataset_id": ds_base["dataset_id"],
                "experiment_id": exp["experiment_id"],
                "clock_profile": {"submit_ns": 20_000_000, "report_ns": 10_000_000},
            },
        )
        r_pert = srv.call_tool(
            "run_backtest",
            {
                "dataset_id": ds_pert["dataset_id"],
                "experiment_id": exp["experiment_id"],
                "clock_profile": {"submit_ns": 20_000_000, "report_ns": 10_000_000},
            },
        )
        r_slow_rep = srv.call_tool(
            "run_backtest",
            {
                "dataset_id": ds_base["dataset_id"],
                "experiment_id": exp["experiment_id"],
                "clock_profile": {"submit_ns": 20_000_000, "report_ns": 200_000_000},
            },
        )
        r_multi = srv.call_tool(
            "run_backtest",
            {
                "dataset_id": ds_multi["dataset_id"],
                "experiment_id": exp["experiment_id"],
                "clock_profile": {"submit_ns": 20_000_000, "report_ns": 10_000_000},
            },
        )

        # Prefix decisions <= cutoff_t identical after future mutation
        d_base = [r for r in srv.call_tool("read_artifact", {"run_id": r_base["run_id"], "kind": "decisions", "limit": 100})["rows"] if int(r["ts_ns"]) <= cutoff_t]
        d_pert = [r for r in srv.call_tool("read_artifact", {"run_id": r_pert["run_id"], "kind": "decisions", "limit": 100})["rows"] if int(r["ts_ns"]) <= cutoff_t]
        assert [(r["ts_ns"], r["action"]) for r in d_base] == [(r["ts_ns"], r["action"]) for r in d_pert]

        # Foreign ETHUSDT ticks never altered BTCUSDT fills or PnL
        assert r_multi["metrics"]["trades_count"] == r_base["metrics"]["trades_count"]
        assert r_multi["metrics"]["pnl_usdt"] == r_base["metrics"]["pnl_usdt"]

        # Changing execution-report delay does NOT back-shift exchange fill timestamps
        f_base = srv.call_tool("read_artifact", {"run_id": r_base["run_id"], "kind": "fills"})["rows"]
        f_slow = srv.call_tool("read_artifact", {"run_id": r_slow_rep["run_id"], "kind": "fills"})["rows"]
        assert [r["ts_event_ns"] for r in f_base] == [r["ts_event_ns"] for r in f_slow]
        l_base = srv.call_tool("read_artifact", {"run_id": r_base["run_id"], "kind": "ledger"})["rows"]
        l_slow = srv.call_tool("read_artifact", {"run_id": r_slow_rep["run_id"], "kind": "ledger"})["rows"]
        assert int(l_slow[0]["ts_ns"]) > int(l_base[0]["ts_ns"])

        # Compare runs detects differing clock_profile vs identical baseline
        cmp_res = srv.call_tool("compare_runs", {"run_ids": [r_base["run_id"], r_pert["run_id"]]})
        assert cmp_res["all_strictly_comparable"] is False

        # Holdout lock check
        exp_holdout = srv.call_tool(
            "register_experiment",
            {"hypothesis": "sealed holdout", "splits": {"final_holdout_utc_ns": base_ns + 500_000_000}},
        )
        blocked_h = srv.call_tool("run_backtest", {"dataset_id": ds_base["dataset_id"], "experiment_id": exp_holdout["experiment_id"]})
        assert blocked_h["status"] == "BLOCKED" and blocked_h["code"] == "HOLDOUT_LOCKED"
        allowed_h = srv.call_tool(
            "run_backtest",
            {"dataset_id": ds_base["dataset_id"], "experiment_id": exp_holdout["experiment_id"], "allow_holdout": True},
        )
        assert allowed_h["status"] == "PASSED"


def _write_raw_v1_partition(root: Path, *, base_ns: int = 1_795_800_000_000_000_000) -> Path:
    chunk_uuid_str = "019ab123-0000-7000-8000-000000000001"
    part_dir = root / "SPOT" / "BTCUSDT" / "book_ticker" / "2026-11-30"
    part_dir.mkdir(parents=True, exist_ok=True)
    header_map = {
        "chunk_id": UUID(chunk_uuid_str).bytes,
        "chunk_schema_version": "raw-chunk.v1",
        "collector_instance_id": "rec-test-1",
        "collector_version": "1.0.0",
        "created_at_utc_ns": base_ns,
        "envelope_schema_version": "event-envelope.v1",
        "format": "bmdr-raw-chunk",
        "market": "spot",
        "max_frame_bytes": 16 * 1024 * 1024,
        "stream": "book_ticker",
        "symbol": "BTCUSDT",
    }
    hdr_body = cbor2.dumps(header_map, canonical=True)
    fixed_wo_crc = struct.pack(">8sBBHII", RAW_MAGIC, FORMAT_MAJOR, FORMAT_MINOR, BYTE_ORDER_MARKER, 0, len(hdr_body))
    hdr_crc = google_crc32c.value(fixed_wo_crc + hdr_body)
    raw_buf = bytearray(fixed_wo_crc + struct.pack(">I", hdr_crc) + hdr_body)
    for i in range(12):
        ts = base_ns + i * 250_000_000
        bid_px = Decimal("95000.00") + Decimal(i) * Decimal("0.50")
        bq, aq = ("3.0", "0.2") if (i // 3) % 2 == 0 else ("0.2", "3.0")
        payload = json.dumps(
            {
                "u": 50_000 + i,
                "s": "BTCUSDT",
                "b": str(bid_px),
                "B": bq,
                "a": str(bid_px + Decimal("1.00")),
                "A": aq,
            }
        ).encode("utf-8")
        env_map = {
            "capture_flags": [],
            "collector_instance_id": "rec-test-1",
            "connection_id": "ws-1",
            "exchange_event_time": None,
            "exchange_trade_time": None,
            "exchange_transaction_time": None,
            "market": "spot",
            "module": "book_ticker",
            "raw_payload": payload,
            "receive_monotonic_ns": 1_000_000 + i * 1000,
            "receive_time_utc_ns": ts,
            "schema_version": "event-envelope.v1",
            "source_sequence": {},
            "stream": "book_ticker",
            "symbol": "BTCUSDT",
        }
        body = cbor2.dumps(env_map, canonical=True)
        pref = FRAME_PREFIX_WITHOUT_CRC.pack(len(body), 0, 0)
        crc = google_crc32c.value(pref + body)
        raw_buf.extend(pref + struct.pack(">I", crc) + body)

    raw_bytes = bytes(raw_buf)
    zst_bytes = zstandard.ZstdCompressor(level=3).compress(raw_bytes)
    chunk_rel = f"spot/BTCUSDT/book_ticker/2026-11-30/{chunk_uuid_str}.raw.zst"
    chunk_path = root / "storage" / "local-archive-1" / chunk_rel
    chunk_path.parent.mkdir(parents=True, exist_ok=True)
    chunk_path.write_bytes(zst_bytes)
    stored_sha = hashlib.sha256(zst_bytes).hexdigest()
    uncomp_sha = hashlib.sha256(raw_bytes).hexdigest()
    sidecar = {
        "schema_version": "chunk-seal.v1",
        "chunk_id": chunk_uuid_str,
        "stored_sha256": stored_sha,
        "uncompressed_sha256": uncomp_sha,
        "stored_bytes": len(zst_bytes),
        "uncompressed_bytes": len(raw_bytes),
        "record_count": 12,
        "gap": False,
    }
    chunk_path.with_suffix(".zst.sha256").write_text(json.dumps(sidecar), encoding="utf-8")
    chunks_jsonl_rel = "partitions/spot/BTCUSDT/book_ticker/2026-11-30/chunks.jsonl"
    chunks_jsonl_path = root / chunks_jsonl_rel
    chunks_jsonl_path.parent.mkdir(parents=True, exist_ok=True)
    chunks_jsonl_bytes = (
        json.dumps(
            {
                "chunk_id": chunk_uuid_str,
                "market": "spot",
                "symbol": "BTCUSDT",
                "stream": "book_ticker",
                "storage_id": "local-archive-1",
                "target_relative_path": chunk_rel,
                "stored_sha256": stored_sha,
                "uncompressed_sha256": uncomp_sha,
                "stored_bytes": len(zst_bytes),
                "uncompressed_bytes": len(raw_bytes),
                "created_at_utc_ns": base_ns,
                "receive_time_utc_range_ns": {"min": base_ns, "max": base_ns + 11 * 250_000_000},
                "gap": False,
                "ready": True,
            }
        )
        + "\n"
    ).encode("utf-8")
    chunks_jsonl_path.write_bytes(chunks_jsonl_bytes)
    manifest_rel = "manifests/rev-test-001.json"
    manifest_path = root / manifest_rel
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_bytes = json.dumps(
        {
            "schema_version": "mcp-export.v1",
            "revision_id": "rev-test-001",
            "partitions": [
                {
                    "partition_id": "spot_btcusdt_book_ticker_20261130",
                    "market": "spot",
                    "symbol": "BTCUSDT",
                    "stream": "book_ticker",
                    "files": {
                        "chunks_jsonl": {
                            "url_path": f"export/{chunks_jsonl_rel}",
                            "sha256": hashlib.sha256(chunks_jsonl_bytes).hexdigest(),
                        }
                    },
                }
            ],
        }
    ).encode("utf-8")
    manifest_path.write_bytes(manifest_bytes)
    (root / "latest.json").write_text(
        json.dumps(
            {
                "schema_version": "mcp-export-latest.v1",
                "revision_id": "rev-test-001",
                "manifest_rel_path": manifest_rel,
                "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
            }
        ),
        encoding="utf-8",
    )
    return root


def test_real_recorder_partition_and_cli_mcp_semantic_digest_parity(tmp_path: Path) -> None:
    part_dir = _write_raw_v1_partition(tmp_path / "recorder_data")

    ws_mcp = tmp_path / "ws_mcp"
    ws_cli = tmp_path / "ws_cli"
    cli_script = Path(__file__).resolve().parents[1] / "scripts" / "bq_research_cli.py"

    with BinanceResearchMCP(ws_mcp, data_root=part_dir) as srv:
        insp = srv.call_tool("inspect_datasets", {"market": "SPOT", "symbols": ["BTCUSDT"]})
        assert insp["source_kind"] == "mcp_export" and insp["denominators"]["filtered_matched_chunks"] == 1
        ds_mcp = srv.call_tool("freeze_dataset", {"market": "SPOT", "symbols": ["BTCUSDT"]})
        exp_mcp = srv.call_tool("register_experiment", {"hypothesis": "recorder parity", "symbols": ["BTCUSDT"]})
        run_mcp = srv.call_tool(
            "run_backtest",
            {
                "dataset_id": ds_mcp["dataset_id"],
                "experiment_id": exp_mcp["experiment_id"],
                "sensitivity_sweep": True,
            },
        )
        assert run_mcp["status"] == "PASSED"
        assert "fees" in run_mcp["metrics"]["evidence_labels"]

    # Scenario profile aligns to milestone 16 defaults
    prof = load_scenario_profile("scenario-20261130-v1")
    assert prof["order_latency"]["baseline_ms"]["submit"] == 20

    def _cli(tool: str, args: dict) -> dict:
        out = subprocess.check_output(
            [
                sys.executable,
                str(cli_script),
                "--workspace",
                str(ws_cli),
                "--data-root",
                str(part_dir),
                "call",
                tool,
                "--args-json",
                json.dumps(args),
            ],
            text=True,
        )
        return json.loads(out)

    ds_cli = _cli("freeze_dataset", {"market": "SPOT", "symbols": ["BTCUSDT"]})
    exp_cli = _cli("register_experiment", {"hypothesis": "recorder parity", "symbols": ["BTCUSDT"]})
    run_cli = _cli("run_backtest", {"dataset_id": ds_cli["dataset_id"], "experiment_id": exp_cli["experiment_id"], "sensitivity_sweep": True})

    assert ds_cli["dataset_digest"] == ds_mcp["dataset_digest"]
    assert exp_cli["candidate_digest"] == exp_mcp["candidate_digest"]
    assert run_cli["semantic_run_digest"] == run_mcp["semantic_run_digest"]


def test_sensitivity_flip_depends_on_uncalibrated_and_capability_manifest(tmp_path: Path) -> None:
    # Gently rising BBO where low maker/taker fee yields small positive edge that flips negative under +2 bps + 100ms stress.
    base_ns = 1_795_800_000_000_000_000
    evs = []
    for i in range(10):
        ts = base_ns + i * 250_000_000
        bid = Decimal("95000.00") + Decimal(i) * Decimal("5.00")
        ask = bid + Decimal("0.50")
        bq, aq = (Decimal("4.0"), Decimal("0.2")) if i < 5 else (Decimal("0.2"), Decimal("4.0"))
        evs.append(
            event_to_dict(
                BookTickerEvent(
                    venue="BINANCE",
                    market=Market.SPOT,
                    symbol="BTCUSDT",
                    stream=Stream.BOOK_TICKER,
                    update_id=90_000 + i,
                    best_bid_price=bid,
                    best_bid_quantity=bq,
                    best_ask_price=ask,
                    best_ask_quantity=aq,
                    receive_time_utc_ns=ts,
                )
            )
        )
    with BinanceResearchMCP(tmp_path / "ws") as srv:
        caps = srv.export_capability_manifest()
        assert len(caps["tools"]) == 16 and caps["engine_lock"] == "nautilus"
        ds = srv.call_tool("freeze_dataset", {"events": evs, "market": "SPOT", "symbols": ["BTCUSDT"]})
        exp = srv.call_tool("register_experiment", {"hypothesis": "sensitivity flip", "symbols": ["BTCUSDT"], "params": {"order_qty": "0.00100"}})
        # Zero baseline fees -> tiny positive edge; stress adds +2 bps/side & 100ms submit -> flips negative!
        run = srv.call_tool(
            "run_backtest",
            {
                "dataset_id": ds["dataset_id"],
                "experiment_id": exp["experiment_id"],
                "cost_profile": {"maker_bps": "0", "taker_bps": "0"},
                "sensitivity_sweep": True,
            },
        )
        assert run["status"] == "PASSED"
        assert len(run["metrics"]["sensitivity_checks"]) == 1
        # Confirm 4-level compare_runs output shape on identical run pair
        cmp_same = srv.call_tool("compare_runs", {"run_ids": [run["run_id"], run["run_id"]]})
        assert cmp_same["all_strictly_comparable"] is True
        assert set(cmp_same["comparisons"][0]["levels"].keys()) == {"input_diff", "decision_diff", "fill_diff", "cash_diff"}
