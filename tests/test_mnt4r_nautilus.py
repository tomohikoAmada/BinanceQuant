"""M-NT4R Nautilus integration tests covering R1/R3/R4/R5/R6/R7/R10."""
from __future__ import annotations

from decimal import Decimal
import gzip
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

pytest.importorskip("nautilus_trader.adapters.sandbox")

from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.common import LogLevel
from nautilus_trader.config import BacktestEngineConfig, LoggerConfig
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.model import (
    AccountType,
    BookAction,
    BookType,
    Currency,
    InstrumentId,
    MarkPriceUpdate,
    Money,
    OmsType,
    Price,
    Quantity,
    QuoteTick,
    TraderId,
    Venue,
)

from bq_feed.events import Market
from bq_nautilus.instruments import BmdInstrumentSpec, UnknownInstrumentSpecError, spec_from_exchange_info_entry
from bq_nautilus.ml_bridge import CausalFeatureBridge, InstrumentIdentityError
from bq_nautilus.mnt4_risk import Mnt4RiskConfig, PersistentUtcRiskStateStore, SynchronousRiskGate
from bq_nautilus.mnt4_sandbox import (
    HourlySanitizedWriter,
    SandboxHourlyAuditStrategy,
    SandboxHourlyAuditStrategyConfig,
    replay_sealed_hour,
    replay_sealed_run,
    verify_soak_run,
)
from bq_nautilus.mnt4_simulation import ThreeStageLatencyProfile, _run_l2_sim, run_mnt4_market_simulation_suite
from bq_nautilus.recorder import L2SequenceBridge, inspect_recorder_cache, load_mcp_export_chunks
from bq_nautilus.usdm_accounting import IsolatedUsdmLedger
from bq_nautilus.usdm_runner import UsdmPerpAuditStrategyConfig, run_usdm_backtest


def _spot_btc_inst() -> object:
    return BmdInstrumentSpec(
        market=Market.SPOT,
        symbol="BTCUSDT",
        base_asset="BTC",
        quote_asset="USDT",
        tick_size=Decimal("0.01"),
        step_size=Decimal("0.00001"),
        min_notional=Decimal("5.0"),
        observe_time_utc_ns=1_795_700_000_000_000_000,
        min_quantity=Decimal("0.00001"),
        max_quantity=Decimal("9000.0"),
        trading_status="TRADING",
    ).to_nautilus_instrument()


def test_r1_l2_bridge_drops_idempotent_duplicate_conflict_and_seam_bounds() -> None:
    inst = _spot_btc_inst()
    b = L2SequenceBridge()
    b.apply_snapshot(
        instrument=inst,
        bids=[(Decimal("100"), Decimal("5"))],
        asks=[(Decimal("110"), Decimal("1"))],
        last_update_id=700,
        ts_event=100,
        ts_init=100,
    )
    # 1. Contiguous UID with ingress_drop flag MUST GAP!
    d_drop, g_drop = b.apply_depth_update(
        market=Market.USDM,
        instrument=inst,
        first_update_id=699,
        final_update_id=700,
        previous_final_update_id=650,
        bids=[(Decimal("100"), Decimal("5"))],
        asks=[],
        ts_event=110,
        ts_init=110,
        quality_flags=("ingress_drop",),
    )
    assert g_drop is True and b.synced is False and d_drop.deltas[0].action == BookAction.CLEAR

    # 2. Clean USD-M seam with deeper level 90x7 isolates deeper level with provenance & keeps snapshot synced
    b2 = L2SequenceBridge()
    b2.apply_snapshot(
        instrument=inst,
        bids=[(Decimal("100"), Decimal("5"))],
        asks=[(Decimal("110"), Decimal("1"))],
        last_update_id=700,
        ts_event=100,
        ts_init=100,
    )
    d_seam, g_seam = b2.apply_depth_update(
        market=Market.USDM,
        instrument=inst,
        first_update_id=699,
        final_update_id=700,
        previous_final_update_id=650,
        bids=[(Decimal("90"), Decimal("7"))],
        asks=[],
        ts_event=110,
        ts_init=110,
    )
    assert g_seam is False and b2.synced is True and d_seam is None
    assert b2.isolated_deep_bids[Decimal("90")] == Decimal("7")

    # 3. Accepted 701 repeated verbatim is idempotent; conflicting 701 GAPS!
    d1, g1 = b2.apply_depth_update(
        market=Market.USDM,
        instrument=inst,
        first_update_id=701,
        final_update_id=701,
        previous_final_update_id=700,
        bids=[(Decimal("100"), Decimal("6"))],
        asks=[],
        ts_event=120,
        ts_init=120,
    )
    assert g1 is False and d1 is not None and b2.synced is True
    d_dup, g_dup = b2.apply_depth_update(
        market=Market.USDM,
        instrument=inst,
        first_update_id=701,
        final_update_id=701,
        previous_final_update_id=700,
        bids=[(Decimal("100"), Decimal("6"))],
        asks=[],
        ts_event=121,
        ts_init=121,
    )
    assert g_dup is False and d_dup is None and b2.synced is True
    d_conf, g_conf = b2.apply_depth_update(
        market=Market.USDM,
        instrument=inst,
        first_update_id=701,
        final_update_id=701,
        previous_final_update_id=700,
        bids=[(Decimal("100"), Decimal("999"))],
        asks=[],
        ts_event=122,
        ts_init=122,
    )
    assert g_conf is True and b2.synced is False and d_conf.deltas[0].action == BookAction.CLEAR


def test_r3_r4_ml_bridge_isolates_foreign_symbols_and_avoids_fake_mark_imputation() -> None:
    bridge = CausalFeatureBridge(market=Market.SPOT, symbol="BTCUSDT")
    t_btc = QuoteTick(
        InstrumentId.from_str("BTCUSDT.BINANCE"),
        Price.from_str("99.00"),
        Price.from_str("101.00"),
        Quantity.from_str("1.00000"),
        Quantity.from_str("1.00000"),
        100,
        100,
    )
    t_eth = QuoteTick(
        InstrumentId.from_str("ETHUSDT.BINANCE"),
        Price.from_str("9.00"),
        Price.from_str("11.00"),
        Quantity.from_str("1.00000"),
        Quantity.from_str("1.00000"),
        200,
        200,
    )
    assert bridge.on_quote(t_btc, record=True) is not None
    assert bridge.on_quote(t_eth, record=True) is None
    assert bridge.foreign_instrument_rejections == 1
    rows, labels, _ = bridge.build_forward_horizon_dataset()
    assert rows == [] and labels == []

    strict_bridge = CausalFeatureBridge(market=Market.SPOT, symbol="BTCUSDT", strict_instrument=True)
    with pytest.raises(InstrumentIdentityError):
        strict_bridge.on_quote(t_eth)

    usdm_bridge = CausalFeatureBridge(market=Market.USDM, symbol="BTCUSDT")
    obs = usdm_bridge.on_mark_price(
        MarkPriceUpdate(InstrumentId.from_str("BTCUSDT-PERP.BINANCE"), Price.from_str("100.00"), 1_000_000, 1_000_000)
    )
    assert obs is not None
    assert obs["index_price"] is None
    assert obs["estimated_settle_price"] is None
    assert obs["predicted_funding_rate"] is None
    assert obs["next_funding_time_ms"] is None
    assert set(obs["missing_fields"]) == {"index_price", "estimated_settle_price", "predicted_funding_rate", "next_funding_time_ms"}


def test_r5_report_latency_never_changes_first_fill_and_shifts_report_visibility() -> None:
    inst = _spot_btc_inst()
    t0 = 1_795_700_000_000_000_000
    quotes = [
        (t0 + ms * 1_000_000, [("99.00", "1.00000")], [(ask, "1.00000")])
        for ms, ask in [(0, "100.00"), (5, "103.00"), (200, "103.00")]
    ]
    fills_px = []
    report_times = []
    for rep_ms in (0, 10, 25):
        sim = _run_l2_sim(
            instrument=inst,
            snapshots=quotes,
            actions=[{"kind": "market_buy", "on_batch": 1, "qty": "0.10000", "tag": "probe"}],
            latency=ThreeStageLatencyProfile(report_to_strategy_ns=rep_ms * 1_000_000),
        )
        fills_px.append([f["px"] for f in sim["fills"]])
        report_times.append(sim["strategy_visible_fills"][0]["report_delivered_ts_ns"] - sim["fills"][0]["ts_event"])
    assert fills_px == [["100.00"], ["100.00"], ["100.00"]]
    assert report_times == [0, 10_000_000, 25_000_000]

    suite = run_mnt4_market_simulation_suite(spot_btc_instrument=inst)
    assert suite["case6_report_latency_independence"]["0ms"]["first_fill_px"] == "100.00"
    assert suite["case6_report_latency_independence"]["25ms"]["first_fill_px"] == "100.00"


def test_r7_audit_rejects_equity_diff_param_mismatch_and_verifies_continuous_vs_chained_run(tmp_path: Path) -> None:
    inst = _spot_btc_inst()
    sdir = tmp_path / "sandbox"
    sdir.mkdir(parents=True)
    cfg = Mnt4RiskConfig(
        environment="SANDBOX",
        account_id="MNT4R-SBX",
        trader_id="MNT4R-SBX",
        allowed_markets=frozenset({"SPOT"}),
        allowed_symbols=frozenset({"BTCUSDT"}),
        starting_equity_usdt=Decimal("50"),
        max_daily_loss_usdt=Decimal("2"),
        max_order_notional_usdt=Decimal("50"),
        max_abs_position_qty={"BTCUSDT": Decimal("0.01")},
    )
    store = PersistentUtcRiskStateStore(
        sdir / "risk.sqlite3",
        environment=cfg.environment,
        account_id=cfg.account_id,
        trader_id=cfg.trader_id,
        starting_equity_usdt=cfg.starting_equity_usdt,
        utc_day="2026-11-27",
    )
    gate = SynchronousRiskGate(config=cfg, store=store)
    metrics: dict = {}
    meta = {
        "spot_symbol": "BTCUSDT",
        "risk_starting_equity_usdt": "50",
        "risk_max_daily_loss_usdt": "2",
        "trade_every_n_quotes": 2,
    }
    writer = HourlySanitizedWriter(state_dir=sdir, risk_gate=gate, metrics=metrics, spot_symbol="BTCUSDT", metadata=meta)

    t_h0 = 1_795_762_800_000_000_000  # 2026-11-27T07:00:00Z approx
    quotes = [
        QuoteTick(
            inst.id,
            Price.from_decimal_dp(Decimal("100.00") + Decimal(i % 2), inst.price_precision),
            Price.from_decimal_dp(Decimal("101.00") + Decimal(i % 2), inst.price_precision),
            Quantity.from_str("1.00000"),
            Quantity.from_str("1.00000"),
            t_h0 + (0 if i < 4 else 3600_000_000_000) + (i % 4) * 1_000_000,
            t_h0 + (0 if i < 4 else 3600_000_000_000) + (i % 4) * 1_000_000,
        )
        for i in range(8)
    ]

    engine = BacktestEngine(BacktestEngineConfig(trader_id=TraderId(cfg.trader_id), logging=LoggerConfig(stdout_level=LogLevel.ERROR)))
    try:
        engine.add_venue(
            venue=Venue("BINANCE"),
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("50.00000000 USDT")],
            book_type=BookType.L1_MBP,
            fee_model=MakerTakerFeeModel(Decimal("0.001"), Decimal("0.001")),
            liquidity_consumption=True,
            bar_execution=False,
        )
        engine.add_instrument(inst)
        strat = SandboxHourlyAuditStrategy(
            SandboxHourlyAuditStrategyConfig(
                spot_symbol="BTCUSDT",
                trade_every_n_quotes=2,
                risk_gate=gate,
                hourly_writer=writer,
                metrics=metrics,
                online=False,
                subscribe_factor_usdm=False,
            )
        )
        engine.add_strategy(strat)
        engine.add_data(quotes)
        engine.run()
    finally:
        engine.dispose()
        writer.seal_current_hour(reason="session_end")
        store.close()

    # Direct submit_order() bypass MUST raise PermissionError when RiskGuardedStrategyMixin is active
    from nautilus_trader.model import OrderSide

    unguarded_order = strat.order_factory.market(inst.id, OrderSide.BUY, Quantity.from_str("0.00020"))
    with pytest.raises(PermissionError, match="Direct submit_order"):
        strat.submit_order(unguarded_order)

    assert len(writer.sealed_paths) == 2
    run_rep = replay_sealed_run(writer.sealed_paths, spot_instrument=inst, work_dir=tmp_path / "run_rep")
    assert run_rep["status"] == "PASSED"
    assert run_rep["continuous_vs_chained_exact_match"] is True

    # Equity mismatch alone (while intents & position match!) MUST fail with MISMATCH + CLI exit 1!
    tampered_audit = tmp_path / "tampered.hour-audit.json"
    doc = json.loads(writer.sealed_paths[0].read_text(encoding="utf-8"))
    doc["marked_equity_usdt"] = "49.00000000"
    tampered_audit.write_text(json.dumps(doc), encoding="utf-8")
    rep_eq_bad = replay_sealed_hour(tampered_audit, spot_instrument=inst, work_dir=tmp_path / "bad_eq")
    assert rep_eq_bad["status"] == "MISMATCH" and rep_eq_bad["equity_exact_match"] is False

    # Param mismatch MUST fail!
    rep_param_bad = replay_sealed_hour(writer.sealed_paths[0], spot_instrument=inst, work_dir=tmp_path / "bad_p", trade_every_n_quotes=99)
    assert rep_param_bad["status"] == "MISMATCH"

    # CLI must exit 1 on equity mismatch
    script = Path(__file__).resolve().parents[1] / "scripts" / "mnt4_sandbox_72h.py"
    cli = subprocess.run(
        [sys.executable, str(script), "replay-hour", "--audit", str(tampered_audit), "--work-dir", str(tmp_path / "cli_bad")],
        capture_output=True,
        text=True,
    )
    assert cli.returncode != 0


def test_r10_strict_brackets_refuses_assumed_fixture() -> None:
    spec = BmdInstrumentSpec(
        market=Market.USDM,
        symbol="SOLUSDT",
        base_asset="SOL",
        quote_asset="USDT",
        tick_size=Decimal("0.01"),
        step_size=Decimal("0.01"),
        min_notional=Decimal("5"),
        observe_time_utc_ns=1_795_700_000_000_000_000,
        trading_status="TRADING",
        margin_init=Decimal("0.05"),
        margin_maint=Decimal("0.025"),
    )
    inst = spec.to_nautilus_instrument()
    with pytest.raises(UnknownInstrumentSpecError):
        run_usdm_backtest(
            spec=spec,
            data=[],
            strategy_config=UsdmPerpAuditStrategyConfig(instrument_id=inst.id, allowed_symbol="SOLUSDT"),
            brackets=None,
            strict_brackets=True,
        )

    unk_spec = spec_from_exchange_info_entry(
        {
            "symbol": "BTCUSDT",
            "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                {"filterType": "LOT_SIZE", "stepSize": "0.00001"},
                {"filterType": "MIN_NOTIONAL", "notional": "5"},
            ],
        },
        market=Market.SPOT,
        observe_time_utc_ns=1000,
    )
    assert unk_spec.trading_status == "UNKNOWN"

    code = (
        "import sys; sys.modules['fcntl'] = None; sys.modules['resource'] = None; "
        "import bq_nautilus.mnt4_risk, bq_nautilus.mnt4_sandbox, bq_nautilus.instruments; print('IMPORT_OK')"
    )
    repo_root = Path(__file__).resolve().parents[1]
    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo_root)
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True, env=env)
    assert "IMPORT_OK" in res.stdout


def test_r6_reserved_open_orders_partial_fills_and_midnight_rollover(tmp_path: Path) -> None:
    cfg = Mnt4RiskConfig()
    store = PersistentUtcRiskStateStore(
        tmp_path / "risk.sqlite3",
        environment=cfg.environment,
        account_id=cfg.account_id,
        trader_id=cfg.trader_id,
        starting_equity_usdt=Decimal("50"),
        utc_day="2026-11-26",
    )
    try:
        gate = SynchronousRiskGate(config=cfg, store=store)
        gate.complete_reconciliation(utc_day="2026-11-26")
        store.set_position("SPOT", "BTCUSDT", Decimal("0.01"), Decimal("100"))
        store.upsert_open_order(
            client_order_id="sale-one",
            market="SPOT",
            symbol="BTCUSDT",
            side="SELL",
            order_type="LIMIT",
            qty=Decimal("0.01"),
            leaves_qty=Decimal("0.01"),
            reduce_only=True,
            close_position=False,
            state="OPEN",
        )
        d_over = gate.evaluate_command(
            command_kind="SUBMIT",
            market="SPOT",
            symbol="BTCUSDT",
            side="SELL",
            qty=Decimal("0.01"),
            reference_price=Decimal("100"),
            reduce_only=True,
            now_utc_day="2026-11-26",
        )
        assert d_over.allowed is False
        assert "REDUCE_ONLY" in d_over.reason

        assert store.record_fill_idempotent(
            market="SPOT",
            symbol="BTCUSDT",
            trade_id="t-part-1",
            client_order_id="sale-one",
            side="SELL",
            qty=Decimal("0.004"),
            price=Decimal("100"),
        )
        rem = store.list_open_orders(symbol="BTCUSDT")
        assert len(rem) == 1 and Decimal(rem[0]["leaves_qty"]) == Decimal("0.006")
        assert store.record_fill_idempotent(
            market="SPOT",
            symbol="BTCUSDT",
            trade_id="t-part-2",
            client_order_id="sale-one",
            side="SELL",
            qty=Decimal("0.006"),
            price=Decimal("100"),
        )
        assert store.list_open_orders(symbol="BTCUSDT") == []

        store.set_position("SPOT", "BTCUSDT", Decimal("0.01"), Decimal("100"))
        store.update_mark_unrealized_pnl(Decimal("2"))
        assert store.marked_equity_usdt() == Decimal("52")
        store.rollover_utc_day("2026-11-27", mark_reconciled=True)
        store.update_mark_unrealized_pnl(Decimal("2"))
        assert store.marked_equity_usdt() == Decimal("52")
        store.update_mark_unrealized_pnl(Decimal("1"))
        assert store.marked_equity_usdt() == Decimal("51")
        assert store.daily_loss_usdt() == Decimal("1")
    finally:
        store.close()


def test_r9_portable_go_cache_layout_and_partial_denominators(tmp_path: Path) -> None:
    root = tmp_path / "go_cache"
    rev_id = "20261130T000000Z-1"
    part_id = "2026-11-30T1-spot"
    cid1 = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    cid2 = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
    raw_rel1 = f"raw/{cid1}.raw.zst"
    side_rel1 = f"manifests/{cid1}.manifest.json"
    storage_dir = root / "storage" / "tgt1"
    (storage_dir / "raw").mkdir(parents=True)
    (storage_dir / "manifests").mkdir(parents=True)
    b1 = b"dummy-zst-1"
    (storage_dir / raw_rel1).write_bytes(b1)
    (storage_dir / side_rel1).write_text("{}", encoding="utf-8")

    def _sha(b: bytes) -> str:
        return hashlib.sha256(b).hexdigest()

    chunks_bytes = (
        json.dumps(
            {
                "chunk_id": cid1,
                "ready": True,
                "market": "spot",
                "symbol": "BTCUSDT",
                "stream": "agg_trade",
                "storage_id": "tgt1",
                "target_relative_path": raw_rel1,
                "external_manifest_relative_path": side_rel1,
                "stored_bytes": len(b1),
                "stored_sha256": _sha(b1),
                "uncompressed_sha256": _sha(b1),
                "created_at_utc_ns": 100,
                "receive_time_utc_range_ns": {"min": 100, "max": 200},
                "gap": False,
            }
        )
        + "\n"
        + json.dumps(
            {
                "chunk_id": cid2,
                "ready": True,
                "market": "spot",
                "symbol": "BTCUSDT",
                "stream": "agg_trade",
                "storage_id": "tgt1",
                "target_relative_path": f"raw/{cid2}.raw.zst",
                "external_manifest_relative_path": f"manifests/{cid2}.manifest.json",
                "stored_bytes": 10,
                "stored_sha256": "0" * 64,
                "uncompressed_sha256": "0" * 64,
                "created_at_utc_ns": 300,
                "receive_time_utc_range_ns": {"min": 300, "max": 400},
                "gap": False,
            }
        )
        + "\n"
    ).encode("utf-8")
    csha = _sha(chunks_bytes)
    snap_idx = root / "snapshots" / "spot" / part_id / csha[:16] / "chunks.jsonl"
    snap_idx.parent.mkdir(parents=True)
    snap_idx.write_bytes(chunks_bytes)

    manifest = {
        "revision_id": rev_id,
        "archive_targets": {"tgt1": {"local_path": "/nonexistent/remote/publisher/path"}},
        "partitions": [
            {
                "market": "spot",
                "partition_id": part_id,
                "files": {"chunks_jsonl": {"url_path": f"export/revisions/{rev_id}/partitions/{part_id}/chunks.jsonl", "sha256": csha}},
            }
        ],
    }
    mbytes = json.dumps(manifest).encode("utf-8")
    mrel = f"revisions/{rev_id}/manifest.json"
    (root / "revisions" / rev_id).mkdir(parents=True)
    (root / mrel).write_bytes(mbytes)
    (root / "latest.json").write_text(json.dumps({"revision_id": rev_id, "manifest_rel_path": mrel, "manifest_sha256": _sha(mbytes)}), encoding="utf-8")

    moved = tmp_path / "moved_go_cache"
    root.rename(moved)
    inv = inspect_recorder_cache(moved, verify_chunk_sha=True)
    assert inv["ready_index_rows"] == 2
    assert inv["locally_present_raw_and_sidecar_rows"] == 1
    assert inv["sha_verified_rows"] == 1
    assert inv["missing_chunk_count"] == 1
    refs = load_mcp_export_chunks(moved)
    assert len(refs) == 1 and refs[0].chunk_id == cid1 and refs[0].artifact_path.is_file()


def _build_sealed_fixture(
    tmp_path: Path,
    *,
    quotes: list[QuoteTick],
    trade_every_n_quotes: int = 2,
    run_id: str = "test-run-001",
    manual_mid_seal_after_idx: int | None = None,
) -> tuple[Path, list[Path], object, dict]:
    inst = _spot_btc_inst()
    sdir = tmp_path / "sandbox"
    sdir.mkdir(parents=True, exist_ok=True)
    cfg = Mnt4RiskConfig(
        environment="SANDBOX",
        account_id="MNT4R-SBX",
        trader_id="MNT4R-SBX",
        allowed_markets=frozenset({"SPOT"}),
        allowed_symbols=frozenset({"BTCUSDT"}),
        starting_equity_usdt=Decimal("50"),
        max_daily_loss_usdt=Decimal("2"),
        max_order_notional_usdt=Decimal("50"),
        max_abs_position_qty={"BTCUSDT": Decimal("0.01")},
    )
    init_day = "2026-11-27"
    store = PersistentUtcRiskStateStore(
        sdir / "risk.sqlite3",
        environment=cfg.environment,
        account_id=cfg.account_id,
        trader_id=cfg.trader_id,
        starting_equity_usdt=cfg.starting_equity_usdt,
        utc_day=init_day,
    )
    gate = SynchronousRiskGate(config=cfg, store=store)
    metrics: dict = {}
    meta = {
        "run_id": run_id,
        "git_sha": "deadbeef1234",
        "nautilus_version": "2.0.0rc9+bmd2",
        "spot_symbol": "BTCUSDT",
        "factor_usdm_symbol": "SOLUSDT",
        "risk_starting_equity_usdt": "50",
        "risk_max_daily_loss_usdt": "2",
        "trade_every_n_quotes": trade_every_n_quotes,
    }
    writer = HourlySanitizedWriter(state_dir=sdir, risk_gate=gate, metrics=metrics, spot_symbol="BTCUSDT", metadata=meta)

    engine = BacktestEngine(
        BacktestEngineConfig(trader_id=TraderId(cfg.trader_id), logging=LoggerConfig(stdout_level=LogLevel.ERROR))
    )
    try:
        engine.add_venue(
            venue=Venue("BINANCE"),
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("50.00000000 USDT")],
            book_type=BookType.L1_MBP,
            fee_model=MakerTakerFeeModel(Decimal("0.001"), Decimal("0.001")),
            liquidity_consumption=True,
            bar_execution=False,
        )
        engine.add_instrument(inst)
        strat = SandboxHourlyAuditStrategy(
            SandboxHourlyAuditStrategyConfig(
                spot_symbol="BTCUSDT",
                trade_every_n_quotes=trade_every_n_quotes,
                risk_gate=gate,
                hourly_writer=writer,
                metrics=metrics,
                online=False,
                subscribe_factor_usdm=False,
            )
        )
        engine.add_strategy(strat)
        if manual_mid_seal_after_idx is not None:
            engine.add_data(quotes[:manual_mid_seal_after_idx])
            engine.run(streaming=True)
            writer.seal_current_hour(reason="manual_segment", reset_window_counters=True)
            writer._open_new_hour(writer.cur_hour or "20261127T07")
            engine.clear_data()
            engine.add_data(quotes[manual_mid_seal_after_idx:])
            engine.run(streaming=True)
            engine.clear_data()
            engine.end()
        else:
            engine.add_data(quotes)
            engine.run()
    finally:
        engine.dispose()
        final_seal = writer.seal_current_hour(reason="session_end")
        store.close()

    (sdir / "run_manifest.json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    summary = {
        "run_id": run_id,
        "git_sha": meta["git_sha"],
        "elapsed_monotonic_secs": 120.0,
        "total_callbacks": writer.run_totals["total_callbacks"],
        "total_spot_callbacks": writer.run_totals["total_spot_callbacks"],
        "total_fills": writer.run_totals["total_fills"],
        "total_intents": writer.run_totals["total_intents"],
        "total_risk_rejections": 0,
        "sealed_audits_count": len(writer.sealed_audit_records),
        "sealed_audits": writer.sealed_audit_records,
        "final_audit_filename": final_seal.name,
        "final_audit_sha256": hashlib.sha256(final_seal.read_bytes()).hexdigest(),
    }
    (sdir / "run_final_summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return sdir, writer.sealed_paths, inst, summary


def test_r7_audit_chain_rejections_incomplete_tail_and_phase_3_plus_5(tmp_path: Path) -> None:
    inst = _spot_btc_inst()
    t_h0 = 1_795_762_800_000_000_000  # 2026-11-27T07:00:00Z
    # 3 quotes in Hour 0 + 5 quotes in Hour 1 -> cumulative schedule must trigger at global quotes 2, 4, 6, 8
    quotes = [
        QuoteTick(
            inst.id,
            Price.from_decimal_dp(Decimal("100.00") + Decimal(i % 2), inst.price_precision),
            Price.from_decimal_dp(Decimal("101.00") + Decimal(i % 2), inst.price_precision),
            Quantity.from_str("1.00000"),
            Quantity.from_str("1.00000"),
            t_h0 + (0 if i < 3 else 3600_000_000_000) + (i if i < 3 else i - 3) * 1_000_000,
            t_h0 + (0 if i < 3 else 3600_000_000_000) + (i if i < 3 else i - 3) * 1_000_000,
        )
        for i in range(8)
    ]
    sdir, paths, inst, _ = _build_sealed_fixture(tmp_path, quotes=quotes, trade_every_n_quotes=2, run_id="phase-3-5")
    assert len(paths) == 2

    # Positive: unchanged 3+5 run passes at EVERY boundary with streaming bounded memory
    ok = replay_sealed_run(paths, spot_instrument=inst, work_dir=tmp_path / "ok")
    assert ok["status"] == "PASSED"
    assert ok["replay_mode"] == "streaming_bounded_memory"
    assert ok["continuous_vs_chained_exact_match"] is True
    assert ok["all_hour_boundaries_exact_match"] is True
    assert ok["continuous_final_schedule_quote_count"] == 8
    assert ok["first_divergence"] is None
    h0 = json.loads(paths[0].read_text(encoding="utf-8"))
    h1 = json.loads(paths[1].read_text(encoding="utf-8"))
    assert h0["schedule_quote_count_end"] == 3 and h0["hour_intents_count"] == 1
    assert h1["schedule_quote_count_start"] == 3 and h1["schedule_quote_count_end"] == 8 and h1["hour_intents_count"] == 3

    # Negative 1: dropping Hour 1 (first_hour_only) -> INSUFFICIENT + CLI exit 1
    trunc = replay_sealed_run(paths[:1], spot_instrument=inst, work_dir=tmp_path / "trunc")
    assert trunc["status"] == "INSUFFICIENT"
    assert any("INCOMPLETE_RUN_NO_SESSION_END" in r for r in trunc["mismatch_reasons"])

    # Negative 2: wrong prev_audit_sha256 -> MISMATCH
    orig_h1 = paths[1].read_bytes()
    doc = json.loads(orig_h1)
    doc["prev_audit_sha256"] = "0" * 64
    paths[1].write_text(json.dumps(doc), encoding="utf-8")
    bad_hash = replay_sealed_run(paths, spot_instrument=inst, work_dir=tmp_path / "bad_hash")
    assert bad_hash["status"] == "MISMATCH"
    assert any("PREV_AUDIT_SHA256_MISMATCH" in r for r in bad_hash["mismatch_reasons"])
    paths[1].write_bytes(orig_h1)

    # Negative 3: wrong risk_rejections_count -> MISMATCH
    doc = json.loads(orig_h1)
    doc["risk_rejections_count"] = 100
    paths[1].write_text(json.dumps(doc), encoding="utf-8")
    bad_rej = replay_sealed_run(paths, spot_instrument=inst, work_dir=tmp_path / "bad_rej")
    assert bad_rej["status"] == "MISMATCH"
    assert any("RISK_REJECTIONS_MISMATCH" in r for r in bad_rej["mismatch_reasons"])
    paths[1].write_bytes(orig_h1)

    # Negative 4: tampered checkpoint_start -> MISMATCH
    doc = json.loads(orig_h1)
    doc["checkpoint_start"]["marked_equity_usdt"] = "42.00"
    paths[1].write_text(json.dumps(doc), encoding="utf-8")
    bad_cp = replay_sealed_run(paths, spot_instrument=inst, work_dir=tmp_path / "bad_cp")
    assert bad_cp["status"] == "MISMATCH"
    assert any("CHECKPOINT_CONTINUITY_MISMATCH" in r for r in bad_cp["mismatch_reasons"])
    paths[1].write_bytes(orig_h1)


def test_r7_utc_day_rollover_and_mid_hour_segment_restart_determinism(tmp_path: Path) -> None:
    inst = _spot_btc_inst()
    # 2026-11-27T23:59:59Z -> 2026-11-28T00:00:01Z (crosses UTC midnight while holding a position + mid-hour segment!)
    t_before_midnight = 1_795_823_999_000_000_000  # 2026-11-27T23:59:59Z
    t_after_midnight = 1_795_824_001_000_000_000   # 2026-11-28T00:00:01Z
    quotes = [
        QuoteTick(
            inst.id,
            Price.from_decimal_dp(Decimal("100.00") + Decimal(i % 2), inst.price_precision),
            Price.from_decimal_dp(Decimal("101.00") + Decimal(i % 2), inst.price_precision),
            Quantity.from_str("1.00000"),
            Quantity.from_str("1.00000"),
            (t_before_midnight + i * 100_000) if i < 5 else (t_after_midnight + (i - 5) * 100_000),
            (t_before_midnight + i * 100_000) if i < 5 else (t_after_midnight + (i - 5) * 100_000),
        )
        for i in range(9)
    ]
    # Segment 0: quotes 0..2 (ends with open BUY position after quote #2!)
    # Segment 1 (same UTC hour 23Z, manual mid-hour seal): quotes 3..4 (quote #4 sells -> flat)
    # Segment 2 (new UTC day 00Z): quotes 5..8 (quotes #6 BUY, #8 SELL across UTC midnight rollover!)
    _, paths, inst, _ = _build_sealed_fixture(
        tmp_path, quotes=quotes, trade_every_n_quotes=2, run_id="utc-rollover-seg", manual_mid_seal_after_idx=3
    )
    assert len(paths) == 3
    rep = replay_sealed_run(paths, spot_instrument=inst, work_dir=tmp_path / "rep_rollover")
    assert rep["status"] == "PASSED", rep
    assert rep["hours_checked"] == 3
    assert rep["all_hour_boundaries_exact_match"] is True
    assert rep["continuous_vs_chained_exact_match"] is True
    assert rep["continuous_final_schedule_quote_count"] == 9


def test_r7_verify_soak_run_manifest_and_duration_guards(tmp_path: Path) -> None:
    inst = _spot_btc_inst()
    t_h0 = 1_795_762_800_000_000_000
    quotes = [
        QuoteTick(
            inst.id,
            Price.from_decimal_dp(Decimal("100.00") + Decimal(i % 2), inst.price_precision),
            Price.from_decimal_dp(Decimal("101.00") + Decimal(i % 2), inst.price_precision),
            Quantity.from_str("1.00000"),
            Quantity.from_str("1.00000"),
            t_h0 + i * 1_000_000,
            t_h0 + i * 1_000_000,
        )
        for i in range(4)
    ]
    sdir, _, inst, _ = _build_sealed_fixture(tmp_path, quotes=quotes, trade_every_n_quotes=2, run_id="soak-verify-01")

    ok = verify_soak_run(sdir, spot_instrument=inst, work_dir=tmp_path / "v_ok", min_duration_secs=60.0, expected_run_id="soak-verify-01")
    assert ok["status"] == "PASSED"

    short = verify_soak_run(sdir, spot_instrument=inst, work_dir=tmp_path / "v_short", min_duration_secs=259200.0)
    assert short["status"] == "INSUFFICIENT"
    assert any("DURATION_BELOW_MIN" in r for r in short["mismatch_reasons"])

    wrong_id = verify_soak_run(sdir, spot_instrument=inst, work_dir=tmp_path / "v_id", expected_run_id="other-run")
    assert wrong_id["status"] == "MISMATCH"

    # CLI verify-soak returns 0 on pass and non-zero on failure
    script = Path(__file__).resolve().parents[1] / "scripts" / "mnt4_sandbox_72h.py"
    cli_fail = subprocess.run(
        [sys.executable, str(script), "verify-soak", "--state-dir", str(sdir), "--work-dir", str(tmp_path / "cli_v_fail"), "--min-duration-secs", "99999"],
        capture_output=True,
        text=True,
    )
    assert cli_fail.returncode != 0


def test_r7_bidirectional_bmdr_cross_check_catches_aba_and_both_directions() -> None:
    from scripts.mnt4_sandbox_72h import _align_ordered_bbo_sequences

    t0 = 1_795_762_800_000_000_000
    A = ("100", "1", "101", "1")
    B = ("100.5", "1", "101.5", "1")
    X = ("102", "1", "103", "1")

    # 1. Exact A -> B -> A match
    sb_ok = [(0, t0 + 10_000_000_000, A), (1, t0 + 20_000_000_000, B), (2, t0 + 30_000_000_000, A)]
    bm_ok = [(0, t0 + 10_005_000_000, A), (1, t0 + 20_005_000_000, B), (2, t0 + 30_005_000_000, A)]
    r_ok = _align_ordered_bbo_sequences(sb_ok, bm_ok, stream_label="SPOT:BTCUSDT", window_start_ns=t0, window_end_ns=t0 + 40_000_000_000)
    assert r_ok["status"] == "PASSED"
    assert r_ok["missed_by_sandbox"] == 0 and r_ok["missed_by_bmdr"] == 0 and r_ok["order_inversions"] == 0

    # 2. A -> B -> A on BMDR vs A -> B on Sandbox MUST fail (proves no set() collapse!)
    sb_drop_aba = [(0, t0 + 10_000_000_000, A), (1, t0 + 20_000_000_000, B)]
    r_aba = _align_ordered_bbo_sequences(sb_drop_aba, bm_ok, stream_label="SPOT:BTCUSDT", window_start_ns=t0, window_end_ns=t0 + 40_000_000_000)
    assert r_aba["status"] == "MISMATCH"
    assert r_aba["missed_by_sandbox"] == 1

    # 3. Extra quote X on Sandbox not in BMDR MUST fail (proves bidirectional check!)
    sb_extra = sb_ok + [(3, t0 + 35_000_000_000, X)]
    r_extra = _align_ordered_bbo_sequences(sb_extra, bm_ok, stream_label="SPOT:BTCUSDT", window_start_ns=t0, window_end_ns=t0 + 40_000_000_000)
    assert r_extra["status"] == "MISMATCH"
    assert r_extra["missed_by_bmdr"] == 1

    # 4. Order inversion (A then B vs B then A) MUST fail
    sb_inv = [(0, t0 + 10_000_000_000, A), (1, t0 + 10_100_000_000, B)]
    bm_inv = [(0, t0 + 10_000_000_000, B), (1, t0 + 10_100_000_000, A)]
    r_inv = _align_ordered_bbo_sequences(sb_inv, bm_inv, stream_label="SPOT:BTCUSDT", window_start_ns=t0, window_end_ns=t0 + 40_000_000_000)
    assert r_inv["status"] == "MISMATCH"
    assert r_inv["order_inversions"] >= 1

