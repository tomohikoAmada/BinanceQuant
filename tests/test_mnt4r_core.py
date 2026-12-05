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


def test_doc22_item6_offline_latency_recalculator_exact_quantiles_and_chain_gate(tmp_path: Path) -> None:
    """Doc 22 §6 regression: exact full-event mmap quantiles across segments, missing/negative clocks, chain gate."""
    import gzip
    import hashlib
    from bq_nautilus.mnt4_latency import recalculate_soak_latency

    sdir = tmp_path / "soak"
    sdir.mkdir()
    base_ts = 1_796_200_000_000_000_000

    # Hour 0: 100 events (60 BTC, 40 SOL), including 1 missing clock, 1 negative unclipped (-5ms),
    # 2 over 1s (1.5s, 12.0s)
    h0_rows = []
    for i in range(58):
        lat_ns = (i + 1) * 1_000_000  # 1ms..58ms
        h0_rows.append({"instrument_id": "BTCUSDT.BINANCE", "ts_init": base_ts + i * 1000, "wall_receive_ns": base_ts + i * 1000 + lat_ns})
    h0_rows.append({"instrument_id": "BTCUSDT.BINANCE", "ts_init": base_ts + 90_000, "wall_receive_ns": base_ts + 90_000 - 5_000_000})  # negative (-5ms -> clamped 0)
    h0_rows.append({"instrument_id": "BTCUSDT.BINANCE", "ts_init": None, "wall_receive_ns": base_ts + 91_000})  # missing clock
    for i in range(38):
        lat_ns = (i + 10) * 1_000_000  # 10ms..47ms
        h0_rows.append({"instrument_id": "SOLUSDT-PERP.BINANCE", "ts_init": base_ts + i * 1000, "wall_receive_ns": base_ts + i * 1000 + lat_ns})
    h0_rows.append({"instrument_id": "SOLUSDT-PERP.BINANCE", "ts_init": base_ts + 92_000, "wall_receive_ns": base_ts + 92_000 + 1_500_000_000})  # >1s
    h0_rows.append({"instrument_id": "SOLUSDT-PERP.BINANCE", "ts_init": base_ts + 93_000, "wall_receive_ns": base_ts + 93_000 + 12_000_000_000})  # >10s

    # Hour 1: 50 events (30 BTC 100..129ms, 20 SOL 200..219ms)
    h1_rows = []
    for i in range(30):
        h1_rows.append({"instrument_id": "BTCUSDT.BINANCE", "ts_init": base_ts + 3_600_000_000_000 + i, "wall_receive_ns": base_ts + 3_600_000_000_000 + i + (100 + i) * 1_000_000})
    for i in range(20):
        h1_rows.append({"instrument_id": "SOLUSDT-PERP.BINANCE", "ts_init": base_ts + 3_600_000_000_000 + i, "wall_receive_ns": base_ts + 3_600_000_000_000 + i + (200 + i) * 1_000_000})

    def _write_seg(idx: int, hour: str, reason: str, rows: list[dict], prev_sha: str | None) -> str:
        ev_p = sdir / f"events_{hour}.jsonl.gz"
        with gzip.open(ev_p, "wt", encoding="utf-8") as fh:
            for r in rows:
                fh.write(json.dumps(r) + "\n")
        ev_sha = hashlib.sha256(ev_p.read_bytes()).hexdigest()
        audit_doc = {
            "run_id": "test-doc22-6",
            "segment_index": idx,
            "hour_utc": hour,
            "seal_reason": reason,
            "prev_audit_sha256": prev_sha,
            "hourly_events_path": str(ev_p),
            "events_sha256": ev_sha,
            "packet_drops": None,
            "packet_drops_source": "unavailable_on_native_sandbox_adapter",
            "gaps_count": 0,
            "visibility_latency_ms": {"sample_truncated": idx == 0, "samples_retained": len(rows), "samples_total": len(rows)},
        }
        ap = sdir / f"audit_{hour}_{reason}.hour-audit.json"
        raw = json.dumps(audit_doc).encode("utf-8")
        ap.write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    sha0 = _write_seg(0, "20261202T08", "utc_hour_rollover", h0_rows, None)
    _write_seg(1, "20261202T09", "session_end", h1_rows, sha0)

    res = recalculate_soak_latency(sdir, workers=1)
    assert res["status"] == "PASSED", res
    assert res["hours_processed"] == 2
    assert res["total_event_rows"] == 150
    assert res["packet_drop_accounting"]["unknown_packet_drop_hours"] == 2
    assert res["packet_drop_accounting"]["observed_packet_drops_total"] is None

    # Independently verify exact floor(p * (n - 1)) across combined valid events (149 valid, 1 missing)
    all_valid = sorted(
        max(0, int(r["wall_receive_ns"]) - int(r["ts_init"]))
        for r in (h0_rows + h1_rows)
        if r["ts_init"] is not None and r["wall_receive_ns"] is not None
    )
    n = len(all_valid)
    assert n == 149
    ov = res["overall_exact"]
    assert ov["count"] == 149
    assert ov["missing_clock"] == 1
    assert ov["negative_unclipped"] == 1
    assert ov["over_1s_count"] == 2
    assert ov["over_10s_count"] == 1
    assert ov["p50_ms"] == round(all_valid[int(0.50 * (n - 1))] / 1e6, 3)
    assert ov["p95_ms"] == round(all_valid[int(0.95 * (n - 1))] / 1e6, 3)
    assert ov["p99_ms"] == round(all_valid[int(0.99 * (n - 1))] / 1e6, 3)

    # Tampering prev_audit_sha256 MUST fail with MISMATCH!
    ap1 = sdir / "audit_20261202T09_session_end.hour-audit.json"
    tampered = json.loads(ap1.read_text(encoding="utf-8"))
    tampered["prev_audit_sha256"] = "0" * 64
    ap1.write_bytes(json.dumps(tampered).encode("utf-8"))
    bad = recalculate_soak_latency(sdir, workers=1)
    assert bad["status"] == "MISMATCH"
    assert any("PREV_AUDIT_SHA256_MISMATCH" in e for e in bad["errors"])
