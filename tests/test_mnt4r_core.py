"""M-NT4R pure-Python regression tests covering R1/R2/R4/R8 across Python 3.12 & 3.13."""
from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest

from bq_feature.engine import FeatureEngine, FeatureState
from bq_feature.export import extract_feature_rows
from bq_feed.events import (
    BookTickerEvent,
    DepthUpdateEvent,
    LiquidationEvent,
    Market,
    OrderBookSnapshotEvent,
    Stream,
    StreamHealthEvent,
)
from bq_feed.parity import STREAM_CAPABILITY_REGISTRY, compare_bidirectional_sequences
from bq_mcp.server import QuantitativeMcpServer
from bq_model.bundle import ModelBundle, fit_walk_forward_model


def test_r1_feature_engine_isolates_streams_clears_stale_book_and_propagates_gap() -> None:
    common = dict(venue="BINANCE", market=Market.SPOT, symbol="BTCUSDT")
    snap = OrderBookSnapshotEvent(
        **common,
        last_update_id=100,
        bids=((Decimal("100"), Decimal("1")),),
        asks=((Decimal("102"), Decimal("1")),),
        receive_time_utc_ns=1_000_000_000,
    )
    gap = StreamHealthEvent(
        **common,
        stream=Stream.DIFF_DEPTH,
        status="GAP",
        reason="ingress_drop",
        observed_time_utc_ns=2_000_000_000,
    )
    other_live = StreamHealthEvent(
        **common,
        stream=Stream.AGG_TRADE,
        status="LIVE",
        reason="trade_stream_alive",
        observed_time_utc_ns=3_000_000_000,
    )
    diff = DepthUpdateEvent(
        **common,
        first_update_id=190,
        final_update_id=191,
        bids=((Decimal("95"), Decimal("1")),),
        asks=(),
        receive_time_utc_ns=4_000_000_000,
    )
    st = FeatureState()
    eng = FeatureEngine()
    v1 = eng.update(st, snap)
    assert v1 is not None and v1.health_valid is True
    eng.on_health(st, gap)
    assert not st.get(Market.SPOT, "BTCUSDT").depth_bids
    eng.on_health(st, other_live)
    assert st.get(Market.SPOT, "BTCUSDT").health_valid is False
    v2 = eng.update(st, diff)
    assert v2 is not None and v2.health_valid is False
    assert not st.get(Market.SPOT, "BTCUSDT").depth_bids

    rows = extract_feature_rows([snap, gap, other_live, diff])
    assert [r["health_valid"] for r in rows] == [True, False]


def test_r4_liquidation_window_pruned_on_quotes_and_missing_clocks_rejected() -> None:
    common = dict(venue="BINANCE", market=Market.USDM, symbol="BTCUSDT")
    eng = FeatureEngine(strict_receive_time=False)
    st = FeatureState()
    t0 = 1_700_000_000_000_000_000
    liq = LiquidationEvent(
        **common,
        side="SELL",
        order_type="LIMIT",
        time_in_force="IOC",
        original_quantity=Decimal("1"),
        price=Decimal("100"),
        order_status="FILLED",
        last_filled_quantity=Decimal("1"),
        accumulated_filled_quantity=Decimal("1"),
        order_trade_time_ms=t0 // 1_000_000,
        receive_time_utc_ns=t0,
        delivery_seq=1,
    )
    eng.update(st, liq)
    assert len(st.get(Market.USDM, "BTCUSDT").liq_events_window) == 1

    # 61 seconds later with only a BookTickerEvent arriving: old liquidation MUST expire!
    q = BookTickerEvent(
        **common,
        best_bid_price=Decimal("99"),
        best_bid_quantity=Decimal("1"),
        best_ask_price=Decimal("101"),
        best_ask_quantity=Decimal("1"),
        receive_time_utc_ns=t0 + 61_000_000_000,
        delivery_seq=2,
    )
    fv = eng.update(st, q)
    assert fv is not None
    assert len(st.get(Market.USDM, "BTCUSDT").liq_events_window) == 0

    # Event missing both receive_time_utc_ns and exchange_event_time_ms must NEVER synthesize timestamp_ns=0!
    clockless = BookTickerEvent(
        **common,
        best_bid_price=Decimal("99"),
        best_bid_quantity=Decimal("1"),
        best_ask_price=Decimal("101"),
        best_ask_quantity=Decimal("1"),
    )
    assert eng.update(FeatureState(), clockless) is None


def test_r2_bidirectional_parity_catches_aba_drop_flip_and_empty_side() -> None:
    # A -> B -> A oscillation where right side dropped B must FAIL even though value sets are equal!
    a = ("100", "1", "101", "1")
    b = ("100.5", "2", "101.5", "1")
    left = [("1", 10, a), ("2", 20, b), ("3", 30, a)]
    right_missing_mid = [("1", 10, a), ("3", 30, a)]
    res_drop = compare_bidirectional_sequences(left, right_missing_mid, stream="book_ticker")
    assert res_drop["status"] == "MISMATCH"
    assert res_drop["left_only_count"] == 1

    # Direction flip (extra/missing swapped)
    res_flip = compare_bidirectional_sequences(right_missing_mid, left, stream="book_ticker")
    assert res_flip["status"] == "MISMATCH"
    assert res_flip["right_only_count"] == 1

    # One-sided empty window -> INSUFFICIENT_EVIDENCE
    res_one = compare_bidirectional_sequences(left, [], stream="book_ticker")
    assert res_one["status"] == "INSUFFICIENT_EVIDENCE"

    # Both sides empty -> NO_OBSERVATION
    res_zero = compare_bidirectional_sequences([], [], stream="liquidation")
    assert res_zero["status"] == "NO_OBSERVATION"

    # Identical bidirectional non-empty streams -> PASSED
    res_ok = compare_bidirectional_sequences(left, left, stream="book_ticker", interior_start_ns=10, interior_end_ns=35)
    assert res_ok["status"] == "PASSED" and res_ok["matched_count"] == 3


def test_r8_mcp_schemas_empty_folds_untested_validation_and_unknown_strategy(tmp_path: Path) -> None:
    rows = [{"timestamp_ns": i, "market": "SPOT", "symbol": "BTCUSDT", "x": float(i)} for i in range(12)]
    _, report = fit_walk_forward_model(
        rows,
        [0.0] * len(rows),
        [1000] * len(rows),
        model_id="empty-folds",
        models_root=tmp_path / "models",
        feature_names=("x",),
    )
    assert report.folds_evaluated == 0
    assert report.status == "INSUFFICIENT"
    assert report.promotable is False
    assert report.diagnostic_only is True
    assert report.oos_mse is None
    assert not (tmp_path / "models" / "empty-folds").exists()
    loaded = ModelBundle.load(Path(report.bundle_dir))
    assert loaded.metadata.promotable is False and loaded.metadata.diagnostic_only is True

    srv = QuantitativeMcpServer(tmp_path / "mcp")
    tools = json.loads(srv.handle_rpc_line('{"jsonrpc":"2.0","id":1,"method":"tools/list"}') or "{}")["result"]["tools"]
    assert len(tools) == 6
    assert all("inputSchema" in t and isinstance(t["inputSchema"], dict) for t in tools)

    val = srv.call_tool("validate_strategy", {"source_code": "def f():\n    return 0"})
    assert val["valid"] is False
    assert val["status"] == "NOT_TESTED"

    with pytest.raises(ValueError, match="Unknown strategy"):
        srv.call_tool("run_backtest", {"events": [], "strategy": "nonexistent_algo"})

    assert ("nautilus_bplus", Market.SPOT, "BTCUSDT", Stream.BOOK_TICKER, "raw_ws") in STREAM_CAPABILITY_REGISTRY
