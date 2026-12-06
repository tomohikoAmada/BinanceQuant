"""M-NT4.5 Nautilus E2E & Adversarial Tests (Python 3.13 + candidate bmd2 & rollback rc9)."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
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
    MarkPriceEvent,
    OrderBookSnapshotEvent,
    ReferenceObservationEvent,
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


def test_as_of_cutoff_exact_three_way_parity_and_warmup_separation(tmp_path: Path) -> None:
    base = 1_795_800_000_000_000_000
    events = _spot_events(24, base_ns=base, step_ns=250_000_000)
    cutoff = base + 4 * 250_000_000  # exactly first 5 quotes
    perturbed = events[:5] + [
        event_to_dict(
            BookTickerEvent(
                venue="BINANCE",
                market=Market.SPOT,
                symbol="BTCUSDT",
                update_id=999_001,
                best_bid_price=Decimal("250000"),
                best_bid_quantity=Decimal("10"),
                best_ask_price=Decimal("250001"),
                best_ask_quantity=Decimal("0.01"),
                receive_time_utc_ns=cutoff + 250_000_000,
            )
        )
    ]
    with BinanceResearchMCP(tmp_path / "ws") as srv:
        ds_full = srv.call_tool("freeze_dataset", {"events": events, "market": "SPOT", "symbols": ["BTCUSDT"]})
        ds_phys = srv.call_tool("freeze_dataset", {"events": events[:5], "market": "SPOT", "symbols": ["BTCUSDT"]})
        ds_pert = srv.call_tool("freeze_dataset", {"events": perturbed, "market": "SPOT", "symbols": ["BTCUSDT"]})
        exp = srv.call_tool(
            "register_experiment",
            {"hypothesis": "as_of 3-way parity", "candidate_name": "neutral_bbo_imbalance_v1", "symbols": ["BTCUSDT"]},
        )

        common_kw = {
            "experiment_id": exp["experiment_id"],
            "initial_state": {"starting_usdt": "100", "starting_base": "1"},
            "clock_profile": {"submit_ns": 0, "report_ns": 0},
        }
        r_phys = srv.call_tool("run_backtest", {"dataset_id": ds_phys["dataset_id"], **common_kw})
        r_asof = srv.call_tool("run_backtest", {"dataset_id": ds_full["dataset_id"], "as_of_utc_ns": str(cutoff), **common_kw})
        r_pert = srv.call_tool("run_backtest", {"dataset_id": ds_pert["dataset_id"], "as_of_utc_ns": str(cutoff), **common_kw})

        assert r_phys["metrics"]["ticks_seen"] == 5
        assert r_asof["metrics"]["ticks_seen"] == 5
        assert r_pert["metrics"]["ticks_seen"] == 5
        assert r_asof["metrics"]["pnl_usdt"] == r_phys["metrics"]["pnl_usdt"] == r_pert["metrics"]["pnl_usdt"]
        assert r_asof["metrics"]["cash_balance_usdt"] == r_phys["metrics"]["cash_balance_usdt"] == r_pert["metrics"]["cash_balance_usdt"]
        assert r_asof["metrics"]["inventory_qty"] == r_phys["metrics"]["inventory_qty"] == r_pert["metrics"]["inventory_qty"]

        for kind in ("decisions", "orders", "fills"):
            a = srv.call_tool("read_artifact", {"run_id": r_phys["run_id"], "kind": kind, "limit": 100})["rows"]
            b = srv.call_tool("read_artifact", {"run_id": r_asof["run_id"], "kind": kind, "limit": 100})["rows"]
            c = srv.call_tool("read_artifact", {"run_id": r_pert["run_id"], "kind": kind, "limit": 100})["rows"]
            if kind == "decisions":
                norm = lambda rows: [(r["ts_ns"], r["action"], r["reason"]) for r in rows]
            elif kind == "orders":
                norm = lambda rows: [(r["ts_submit_ns"], r["side"], r["qty"], r["reason"]) for r in rows]
            else:
                norm = lambda rows: [(r["ts_event_ns"], r["side"], r["qty"], r["px"], r["fee_usdt"]) for r in rows]
            assert norm(a) == norm(b) == norm(c)

        # Warmup separation: warmup ticks update state only, never submit orders or enter evaluation ticks_seen
        eval_start = base + 4 * 250_000_000
        ds_warm = srv.call_tool(
            "freeze_dataset",
            {
                "events": events[:10],
                "market": "SPOT",
                "symbols": ["BTCUSDT"],
                "start_utc_ns": str(eval_start),
                "end_utc_ns": str(base + 10 * 250_000_000),
                "warmup_ns": str(4 * 250_000_000),
            },
        )
        r_warm = srv.call_tool("run_backtest", {"dataset_id": ds_warm["dataset_id"], **common_kw})
        assert r_warm["metrics"]["warmup_ticks_seen"] == 4
        assert r_warm["metrics"]["ticks_seen"] == 6
        warm_orders = srv.call_tool("read_artifact", {"run_id": r_warm["run_id"], "kind": "orders", "limit": 50})["rows"]
        assert all(int(o["ts_submit_ns"]) >= eval_start for o in warm_orders)


def test_stream_quality_gap_gate_bbo_trade_l2_foreign_gen_snapshot_and_exploratory(tmp_path: Path) -> None:
    base = 1_795_800_000_000_000_000
    usdm = [
        event_to_dict(
            BookTickerEvent(
                venue="BINANCE",
                market=Market.USDM,
                symbol="SOLUSDT",
                update_id=i + 1,
                best_bid_price=Decimal(150 + i),
                best_bid_quantity=Decimal("3"),
                best_ask_price=Decimal("150.01") + Decimal(i),
                best_ask_quantity=Decimal("1"),
                exchange_event_time_ms=(base + i * 250_000_000) // 1_000_000,
                exchange_transaction_time_ms=(base + i * 250_000_000) // 1_000_000,
                receive_time_utc_ns=base + i * 250_000_000,
            )
        )
        for i in range(12)
    ]
    with BinanceResearchMCP(tmp_path / "ws") as srv:
        exp = srv.call_tool(
            "register_experiment",
            {
                "hypothesis": "stream quality gate",
                "market": "USD_M_PERPETUAL",
                "symbols": ["SOLUSDT"],
                "candidate_name": "usdm_isolated_trend_v1",
                "params": {"order_qty": "1.0"},
            },
        )
        # 1. Bad BBO + active agg_trade + foreign ETHUSDT LIVE + stale connection_generation LIVE -> MUST stay blocked!
        gap_bbo = event_to_dict(
            StreamHealthEvent(
                "BINANCE", Market.USDM, "SOLUSDT", Stream.BOOK_TICKER, "GAP", "review_gap",
                observed_time_utc_ns=base - 100_000_000, connection_generation=2,
            )
        )
        active_trade = event_to_dict(
            AggTradeEvent(
                "BINANCE", Market.USDM, "SOLUSDT", aggregate_trade_id=501,
                price=Decimal("150.05"), quantity=Decimal("1"), first_trade_id=1, last_trade_id=1,
                trade_time_ms=base // 1_000_000, buyer_is_maker=False, receive_time_utc_ns=base + 10_000_000,
            )
        )
        live_trade = event_to_dict(
            StreamHealthEvent(
                "BINANCE", Market.USDM, "SOLUSDT", Stream.AGG_TRADE, "LIVE", "trade_ok",
                observed_time_utc_ns=base + 20_000_000, connection_generation=2,
            )
        )
        foreign_live = event_to_dict(
            StreamHealthEvent(
                "BINANCE", Market.USDM, "ETHUSDT", Stream.BOOK_TICKER, "LIVE", "eth_ok",
                observed_time_utc_ns=base + 30_000_000, connection_generation=3,
            )
        )
        stale_gen_live = event_to_dict(
            StreamHealthEvent(
                "BINANCE", Market.USDM, "SOLUSDT", Stream.BOOK_TICKER, "LIVE", "old_gen_live",
                observed_time_utc_ns=base + 40_000_000, connection_generation=1,
            )
        )
        ds_bad = srv.call_tool(
            "freeze_dataset",
            {
                "events": [gap_bbo, active_trade, live_trade, foreign_live, stale_gen_live, *usdm],
                "market": "USD_M_PERPETUAL",
                "symbols": ["SOLUSDT", "ETHUSDT"],
                "dependency_policy": "strict_no_gap",
            },
        )
        r_bad = srv.call_tool("run_backtest", {"dataset_id": ds_bad["dataset_id"], "experiment_id": exp["experiment_id"], "initial_state": {"starting_usdt": "1000"}})
        assert r_bad["status"] == "INSUFFICIENT_COVERAGE"
        assert r_bad["metrics"]["orders_count"] == 0
        assert r_bad["metrics"]["fills_count"] == 0
        assert r_bad["metrics"]["rejected_unhealthy"] == 12
        decs_bad = srv.call_tool("read_artifact", {"run_id": r_bad["run_id"], "kind": "decisions"})["rows"]
        assert all(d["action"] == "BLOCKED_HEALTH" and "book_ticker" in d["reason"] for d in decs_bad)

        # 2. Bad diff_depth + active BBO -> blocked until valid new OrderBookSnapshotEvent recovers L2!
        snap1 = event_to_dict(
            OrderBookSnapshotEvent(
                "BINANCE", Market.USDM, "SOLUSDT", last_update_id=100,
                bids=((Decimal("150.00"), Decimal("5")),), asks=((Decimal("150.01"), Decimal("5")),),
                receive_time_utc_ns=base - 200_000_000,
            )
        )
        gap_l2 = event_to_dict(
            StreamHealthEvent("BINANCE", Market.USDM, "SOLUSDT", Stream.DIFF_DEPTH, "GAP", "l2_drop", observed_time_utc_ns=base - 50_000_000)
        )
        snap2_recover = event_to_dict(
            OrderBookSnapshotEvent(
                "BINANCE", Market.USDM, "SOLUSDT", last_update_id=200,
                bids=((Decimal("156.00"), Decimal("5")),), asks=((Decimal("156.01"), Decimal("5")),),
                receive_time_utc_ns=base + 5 * 250_000_000 + 50_000_000,
            )
        )
        ds_l2 = srv.call_tool(
            "freeze_dataset",
            {
                "events": [snap1, gap_l2, *usdm[:6], snap2_recover, *usdm[6:]],
                "market": "USD_M_PERPETUAL",
                "symbols": ["SOLUSDT"],
                "dependency_policy": "strict_no_gap",
            },
        )
        r_l2 = srv.call_tool("run_backtest", {"dataset_id": ds_l2["dataset_id"], "experiment_id": exp["experiment_id"], "initial_state": {"starting_usdt": "1000"}, "clock_profile": {"submit_ns": 0}})
        assert r_l2["status"] == "PASSED"
        assert r_l2["metrics"]["rejected_unhealthy"] == 6  # first 6 blocked while diff_depth GAP
        assert r_l2["metrics"]["healthy_ticks_seen"] == 6  # last 6 recovered after valid snapshot
        assert r_l2["metrics"]["orders_count"] >= 1
        decs_l2 = srv.call_tool("read_artifact", {"run_id": r_l2["run_id"], "kind": "decisions", "limit": 20})["rows"]
        assert all("diff_depth" in d["reason"] for d in decs_l2[:6])
        assert r_l2["metrics"]["unhealthy_intervals"][0]["recovered"] is True
        assert r_l2["metrics"]["unhealthy_intervals"][0]["recovery_reason"] == "valid_snapshot_recovery"

        # 3. Exploratory mode outputs unhealthy_intervals & coverage while recording exploratory_gap_ticks
        ds_expl = srv.call_tool(
            "freeze_dataset",
            {"events": [gap_bbo, *usdm], "market": "USD_M_PERPETUAL", "symbols": ["SOLUSDT"], "dependency_policy": "exploratory"},
        )
        r_expl = srv.call_tool("run_backtest", {"dataset_id": ds_expl["dataset_id"], "experiment_id": exp["experiment_id"], "initial_state": {"starting_usdt": "1000"}})
        assert r_expl["metrics"]["exploratory_gap_ticks"] == 12
        assert len(r_expl["metrics"]["unhealthy_intervals"]) == 1


def test_immutable_attempts_concurrent_runs_and_distinct_initial_capital(tmp_path: Path) -> None:
    ws = tmp_path / "ws_conc"
    events = _spot_events(12)
    with BinanceResearchMCP(ws) as srv:
        ds = srv.call_tool("freeze_dataset", {"events": events, "market": "SPOT", "symbols": ["BTCUSDT"]})
        exp = srv.call_tool("register_experiment", {"hypothesis": "immutable attempts", "candidate_name": "neutral_zero_action_v1", "symbols": ["BTCUSDT"]})

        r100 = srv.call_tool("run_backtest", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"], "initial_state": {"starting_usdt": "100"}})
        r200 = srv.call_tool("run_backtest", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"], "initial_state": {"starting_usdt": "200"}})
        r100_retry = srv.call_tool("run_backtest", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"], "initial_state": {"starting_usdt": "100"}})

        assert len({r100["run_id"], r200["run_id"], r100_retry["run_id"]}) == 3
        assert r100["semantic_run_digest"] == r100_retry["semantic_run_digest"]
        assert r100["semantic_run_digest"] != r200["semantic_run_digest"]
        assert srv.call_tool("get_run", {"run_id": r100["run_id"]})["metrics"]["starting_usdt"] == "100"
        assert srv.call_tool("get_run", {"run_id": r200["run_id"]})["metrics"]["starting_usdt"] == "200"

        cmp_cap = srv.call_tool("compare_runs", {"run_ids": [r100["run_id"], r200["run_id"]]})
        assert cmp_cap["all_strictly_comparable"] is False
        assert "initial_state" in cmp_cap["comparisons"][0]["config_differences"]

    # Concurrent calls from two independent BinanceResearchMCP connections to the same workspace
    def _worker(cash: str) -> dict:
        with BinanceResearchMCP(ws) as s:
            return s.call_tool("run_backtest", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"], "initial_state": {"starting_usdt": cash}})

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_worker, "300")
        f2 = pool.submit(_worker, "400")
        c1, c2 = f1.result(), f2.result()
    assert c1["run_id"] != c2["run_id"]
    with BinanceResearchMCP(ws) as srv:
        assert srv.call_tool("get_run", {"run_id": c1["run_id"]})["metrics"]["starting_usdt"] == "300"
        assert srv.call_tool("get_run", {"run_id": c2["run_id"]})["metrics"]["starting_usdt"] == "400"


def test_validate_strategy_shared_candidate_ml_block_not_applicable_and_positive_control(tmp_path: Path) -> None:
    events = _spot_events(26)
    with BinanceResearchMCP(tmp_path / "ws") as srv:
        ds_train = srv.call_tool("freeze_dataset", {"events": events[:14], "market": "SPOT", "symbols": ["BTCUSDT"]})
        ds_full = srv.call_tool("freeze_dataset", {"events": events, "market": "SPOT", "symbols": ["BTCUSDT"]})
        exp = srv.call_tool(
            "register_experiment",
            {
                "hypothesis": "shared validation",
                "candidate_name": "nautilus_causal_ml_v1",
                "splits": {"n_splits": 2, "embargo_ns": 250_000_000},
                "params": {"order_qty": "0.00020", "entry_threshold": 1e-8},
            },
        )
        # Missing model_id -> BOTH validate_strategy and run_backtest MUST return BLOCKED / MODEL_REQUIRED!
        val_no_model = srv.call_tool("validate_strategy", {"dataset_id": ds_full["dataset_id"], "experiment_id": exp["experiment_id"]})
        run_no_model = srv.call_tool("run_backtest", {"dataset_id": ds_full["dataset_id"], "experiment_id": exp["experiment_id"]})
        assert val_no_model["status"] == "BLOCKED" and val_no_model["code"] == "MODEL_REQUIRED"
        assert run_no_model["status"] == "BLOCKED" and run_no_model["code"] == "MODEL_REQUIRED"

        # With valid trained model -> passes shared-engine checks, persists validation_id, marks reference NOT_APPLICABLE,
        # and confirms positive_control_leak_detector catches both future-tail & late-reference leaks!
        trained = srv.call_tool(
            "train_model",
            {"experiment_id": exp["experiment_id"], "dataset_id": ds_train["dataset_id"], "train_build_delay_ns": 500_000_000},
        )
        val_ok = srv.call_tool(
            "validate_strategy",
            {"dataset_id": ds_full["dataset_id"], "experiment_id": exp["experiment_id"], "model_id": trained["model_id"]},
        )
        assert val_ok["status"] == "PASSED"
        assert val_ok["validation_id"].startswith("val-")
        assert val_ok["checks"]["late_reference_non_leakage"]["status"] == "NOT_APPLICABLE"
        assert val_ok["checks"]["positive_control_leak_detector"]["passed"] is True
        assert val_ok["checks"]["positive_control_leak_detector"]["caught_future_tail_leak"] is True
        assert val_ok["checks"]["positive_control_leak_detector"]["caught_late_reference_leak"] is True
        assert val_ok["checks"]["stream_quality_gap_gate"]["passed"] is True
        # Validation artifact readable by validation_id
        val_art = srv.call_tool("read_artifact", {"artifact_id": val_ok["validation_id"]})
        assert val_art["status"] == "OK" and val_art["data"]["validation_id"] == val_ok["validation_id"]


def test_frozen_instrument_spec_fill_profile_sensitivity_status_and_delayed_report_position(tmp_path: Path) -> None:
    base = 1_795_800_000_000_000_000
    # 1. Frozen exchange_info spec with BREAK status blocks new orders
    spec_break = event_to_dict(
        ReferenceObservationEvent(
            venue="BINANCE",
            market=Market.SPOT,
            symbol="BTCUSDT",
            source_kind="exchange_info",
            status="VALID",
            observe_time_utc_ns=base - 1_000_000_000,
            tick_size=Decimal("0.01"),
            step_size=Decimal("0.00001"),
            min_notional=Decimal("5.0"),
            base_asset="BTC",
            quote_asset="USDT",
            trading_status="BREAK",
            source="frozen_exchange_info_fixture",
        )
    )
    events = _spot_events(10, base_ns=base)
    with BinanceResearchMCP(tmp_path / "ws") as srv:
        ds_break = srv.call_tool("freeze_dataset", {"events": [spec_break, *events], "market": "SPOT", "symbols": ["BTCUSDT"]})
        exp = srv.call_tool("register_experiment", {"hypothesis": "spec & fill & delayed pos", "symbols": ["BTCUSDT"], "params": {"order_qty": "0.00100"}})
        r_break = srv.call_tool("run_backtest", {"dataset_id": ds_break["dataset_id"], "experiment_id": exp["experiment_id"]})
        assert r_break["instrument_spec_provenance"]["target_spec_status"] == "measured_frozen_spec"
        assert r_break["instrument_spec_provenance"]["target_trading_status"] == "BREAK"
        assert r_break["metrics"]["orders_count"] == 0
        assert r_break["metrics"]["rejected_unhealthy"] == 10

        # 2. Unsupported fill_profile parameters explicitly blocked
        ds = srv.call_tool("freeze_dataset", {"events": events, "market": "SPOT", "symbols": ["BTCUSDT"]})
        bad_fill1 = srv.call_tool("run_backtest", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"], "fill_profile": {"queue_position_exact_mbo": True}})
        assert bad_fill1["status"] == "BLOCKED" and bad_fill1["code"] == "UNSUPPORTED_FILL_PROFILE"
        bad_fill2 = srv.call_tool("run_backtest", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"], "fill_profile": {"additional_impact_ticks": 3}})
        assert bad_fill2["status"] == "BLOCKED" and bad_fill2["code"] == "UNSUPPORTED_FILL_PROFILE"
        bad_fill3 = srv.call_tool("run_backtest", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"], "fill_profile": {"bar_execution": True}})
        assert bad_fill3["status"] == "BLOCKED" and bad_fill3["code"] == "UNSUPPORTED_FILL_PROFILE"

        # 2b. Unsupported clock_profile parameters explicitly blocked on both validate_strategy and run_backtest
        bad_clk1 = srv.call_tool("run_backtest", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"], "clock_profile": {"report_to_strategy_ns": 200_000_000}})
        assert bad_clk1["status"] == "BLOCKED" and bad_clk1["code"] == "UNSUPPORTED_CLOCK_PROFILE"
        assert "report_to_strategy_ns" in bad_clk1["unsupported_keys"]
        bad_clk2 = srv.call_tool("validate_strategy", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"], "clock_profile": {"report_ns": -1}})
        assert bad_clk2["status"] == "BLOCKED" and bad_clk2["code"] == "UNSUPPORTED_CLOCK_PROFILE"
        bad_clk3 = srv.call_tool("run_backtest", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"], "clock_profile": "unknown_clock_preset"})
        assert bad_clk3["status"] == "BLOCKED" and bad_clk3["code"] == "UNSUPPORTED_CLOCK_PROFILE"
        ok_zero_clk = srv.call_tool("run_backtest", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"], "clock_profile": "zero_latency"})
        assert ok_zero_clk["status"] == "PASSED"
        assert ok_zero_clk["clock_profile_adopted"]["report_ns"] == 0
        assert ok_zero_clk["clock_profile_adopted"]["submit_ns"] == 0

        # 3. Supported one_tick_slippage fill_profile actually alters fill price & sensitivity_sweep=False reports NOT_EVALUATED
        r_def = srv.call_tool("run_backtest", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"], "clock_profile": {"submit_ns": 0, "report_ns": 0}, "fill_profile": {"model": "default"}})
        r_slip = srv.call_tool("run_backtest", {"dataset_id": ds["dataset_id"], "experiment_id": exp["experiment_id"], "clock_profile": {"submit_ns": 0, "report_ns": 0}, "fill_profile": {"model": "one_tick_slippage", "additional_impact_ticks": 1}})
        assert r_def["metrics"]["sensitivity_evaluation_status"] == "NOT_EVALUATED"
        assert r_def["metrics"]["depends_on_uncalibrated_params"] is None
        f_def = srv.call_tool("read_artifact", {"run_id": r_def["run_id"], "kind": "fills"})["rows"]
        f_slip = srv.call_tool("read_artifact", {"run_id": r_slip["run_id"], "kind": "fills"})["rows"]
        assert Decimal(f_slip[0]["px"]) == Decimal(f_def[0]["px"]) + Decimal("0.01")

        # 4. Differential test: venue real position vs strategy-known (report-delayed) position!
        # Tick 0 (t0): strong BUY signal; Tick 1 (t0 + 250ms): strong SELL signal.
        # With report_ns=10ms -> strategy receives BUY fill report before t0+250ms -> submits SELL (2 fills).
        # With report_ns=400ms -> at t0+250ms venue IS long, but strategy-known position is STILL 0 -> NO SELL (1 fill)!
        two_ticks = [
            event_to_dict(BookTickerEvent("BINANCE", Market.SPOT, "BTCUSDT", Decimal("95000.00"), Decimal("5"), Decimal("95001.00"), Decimal("0.2"), update_id=1, receive_time_utc_ns=base)),
            event_to_dict(BookTickerEvent("BINANCE", Market.SPOT, "BTCUSDT", Decimal("95010.00"), Decimal("0.2"), Decimal("95011.00"), Decimal("5"), update_id=2, receive_time_utc_ns=base + 250_000_000)),
        ]
        ds_diff = srv.call_tool("freeze_dataset", {"events": two_ticks, "market": "SPOT", "symbols": ["BTCUSDT"]})
        r_fast_rep = srv.call_tool("run_backtest", {"dataset_id": ds_diff["dataset_id"], "experiment_id": exp["experiment_id"], "clock_profile": {"submit_ns": 0, "report_ns": 10_000_000}})
        r_slow_rep = srv.call_tool("run_backtest", {"dataset_id": ds_diff["dataset_id"], "experiment_id": exp["experiment_id"], "clock_profile": {"submit_ns": 0, "report_ns": 400_000_000}})
        assert r_fast_rep["metrics"]["fills_count"] == 2
        assert r_slow_rep["metrics"]["fills_count"] == 1
        assert r_slow_rep["metrics"]["pending_reports_after_cutoff_count"] == 1
        d_slow = srv.call_tool("read_artifact", {"run_id": r_slow_rep["run_id"], "kind": "decisions"})["rows"]
        # At tick 2, venue_pos_qty was already 0.00100 while strategy_visible_pos_qty remained 0!
        assert Decimal(d_slow[1]["venue_pos_qty"]) == Decimal("0.00100")
        assert Decimal(d_slow[1]["strategy_visible_pos_qty"]) == Decimal("0")
        assert d_slow[1]["action"] == "HOLD"
