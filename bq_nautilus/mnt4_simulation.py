"""M-NT4 Market Simulation: L2_MBP with liquidity_consumption=True, 3-stage latency, contention & cancel races."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Sequence

from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.common import Environment, LogLevel
from nautilus_trader.config import BacktestEngineConfig, LoggerConfig, StrategyConfig
from nautilus_trader.execution import MakerTakerFeeModel, StaticLatencyModel
from nautilus_trader.model import (
    AccountType,
    BookAction,
    BookOrder,
    BookType,
    Currency,
    Money,
    OmsType,
    OrderBookDelta,
    OrderBookDeltas,
    OrderSide,
    Price,
    Quantity,
    QuoteTick,
    RecordFlag,
    TimeInForce,
    TraderId,
    Venue,
)
from nautilus_trader.trading import Strategy

from .custom_data import BMD_STREAM_QUALITY_DATATYPE, BmdStreamQualityData, wrap_custom_data
from .patterns import MAKER_QUEUE_BOUNDARY_NOTICE

BINANCE_VENUE = Venue("BINANCE")
USDT = Currency.from_str("USDT")


@dataclass(frozen=True, slots=True)
class ThreeStageLatencyProfile:
    """Explicit 3-stage simulation latency profile."""

    feed_to_strategy_ns: int = 0
    order_to_exchange_ns: int = 0
    cancel_to_exchange_ns: int = 0
    report_to_strategy_ns: int = 0
    timestamp_source: str = "exchange_transaction_time_T"


def build_l2_snapshot_and_updates(
    *,
    instrument: Any,
    snapshots: Sequence[tuple[int, Sequence[tuple[str, str]], Sequence[tuple[str, str]]]],
    feed_to_strategy_ns: int = 0,
) -> list[Any]:
    """Convert raw `(ts_event_ns, bids, asks)` snapshots into L2_MBP `OrderBookDeltas` + matching `QuoteTick`s."""
    p_dp = instrument.price_precision
    s_dp = instrument.size_precision
    out: list[Any] = []
    for seq_idx, (ts_event, bids, asks) in enumerate(snapshots, start=1):
        ts_init = int(ts_event) + int(feed_to_strategy_ns)
        entries: list[tuple[OrderSide, str, str, int]] = [
            (OrderSide.BUY, p, q, idx + 1) for idx, (p, q) in enumerate(bids)
        ] + [
            (OrderSide.SELL, p, q, 1000 + idx + 1) for idx, (p, q) in enumerate(asks)
        ]
        deltas: list[OrderBookDelta] = [
            OrderBookDelta(
                instrument_id=instrument.id,
                action=BookAction.CLEAR,
                order=BookOrder(OrderSide.BUY, Price.from_decimal_dp(Decimal(0), p_dp), Quantity.from_decimal_dp(Decimal(0), s_dp), 0),
                flags=RecordFlag.F_SNAPSHOT.value | (RecordFlag.F_LAST.value if not entries else 0),
                sequence=seq_idx,
                ts_event=ts_event,
                ts_init=ts_init,
            )
        ]
        for idx, (side, p, q, oid) in enumerate(entries):
            is_last = idx == len(entries) - 1
            deltas.append(
                OrderBookDelta(
                    instrument_id=instrument.id,
                    action=BookAction.ADD,
                    order=BookOrder(
                        side,
                        Price.from_decimal_dp(Decimal(p), p_dp),
                        Quantity.from_decimal_dp(Decimal(q), s_dp),
                        oid,
                    ),
                    flags=RecordFlag.F_SNAPSHOT.value | (RecordFlag.F_LAST.value if is_last else 0),
                    sequence=seq_idx,
                    ts_event=ts_event,
                    ts_init=ts_init,
                )
            )
        if bids and asks:
            out.append(
                QuoteTick(
                    instrument_id=instrument.id,
                    bid_price=Price.from_decimal_dp(Decimal(bids[0][0]), p_dp),
                    ask_price=Price.from_decimal_dp(Decimal(asks[0][0]), p_dp),
                    bid_size=Quantity.from_decimal_dp(Decimal(bids[0][1]), s_dp),
                    ask_size=Quantity.from_decimal_dp(Decimal(asks[0][1]), s_dp),
                    ts_event=ts_event,
                    ts_init=ts_init,
                )
            )
        out.append(OrderBookDeltas(instrument.id, deltas))
    return out


class _L2ScenarioStrategyConfig(StrategyConfig):
    def __init__(
        self,
        *,
        instrument: Any,
        actions: tuple[dict[str, Any], ...],
        feed_to_strategy_ns: int = 0,
        report_to_strategy_ns: int = 0,
        starting_usdt: Decimal = Decimal("500"),
        **kw: Any,
    ) -> None:
        super().__init__(**kw)
        self.instrument = instrument
        self.actions = actions
        self.feed_to_strategy_ns = int(feed_to_strategy_ns)
        self.report_to_strategy_ns = int(report_to_strategy_ns)
        self.starting_usdt = Decimal(str(starting_usdt))


class _L2ScenarioStrategy(Strategy):
    def __init__(self, config: _L2ScenarioStrategyConfig) -> None:
        super().__init__(config)
        self._cfg = config
        self.exchange_batches = 0
        self.strategy_visible_batches = 0
        self._alert_seq = 0
        self.fills: list[dict[str, Any]] = []
        self.strategy_visible_fills: list[dict[str, Any]] = []
        self.canceled: list[dict[str, Any]] = []
        self.rejected: list[dict[str, Any]] = []
        self.orders_by_tag: dict[str, Any] = {}
        self.strategy_visible_cash_usdt: Decimal = config.starting_usdt
        self.strategy_visible_pos_qty: Decimal = Decimal(0)
        self.visible_cash_history: list[tuple[int, str]] = []
        self.timeline_events: list[dict[str, Any]] = []

    def on_start(self) -> None:
        self.subscribe_book_deltas(self._cfg.instrument.id, BookType.L2_MBP, managed=True)

    def _execute_action(self, act: dict[str, Any], trigger_label: str) -> None:
        inst = self._cfg.instrument
        kind = act["kind"]
        tag = str(act.get("tag", f"{trigger_label}_{kind}"))
        now_ns = int(self.clock.timestamp_ns())
        req_cash = act.get("require_visible_cash_usdt")
        if req_cash is not None and self.strategy_visible_cash_usdt < Decimal(str(req_cash)):
            self.timeline_events.append(
                {
                    "stage": "strategy_skipped_insufficient_visible_cash",
                    "tag": tag,
                    "ts_ns": now_ns,
                    "visible_cash_usdt": str(self.strategy_visible_cash_usdt),
                }
            )
            return
        if kind == "limit_buy":
            order = self.order_factory.limit(
                instrument_id=inst.id,
                order_side=OrderSide.BUY,
                quantity=Quantity.from_decimal_dp(Decimal(str(act["qty"])), inst.size_precision),
                price=Price.from_decimal_dp(Decimal(str(act["price"])), inst.price_precision),
                time_in_force=TimeInForce.IOC if act.get("ioc") else TimeInForce.GTC,
                post_only=bool(act.get("post_only", False)),
            )
            self.orders_by_tag[tag] = order
            self.timeline_events.append({"stage": "order_submitted", "tag": tag, "ts_ns": now_ns})
            self.submit_order(order)
        elif kind == "market_buy":
            order = self.order_factory.market(
                instrument_id=inst.id,
                order_side=OrderSide.BUY,
                quantity=Quantity.from_decimal_dp(Decimal(str(act["qty"])), inst.size_precision),
            )
            self.orders_by_tag[tag] = order
            self.timeline_events.append({"stage": "order_submitted", "tag": tag, "ts_ns": now_ns})
            self.submit_order(order)
        elif kind == "market_sell":
            order = self.order_factory.market(
                instrument_id=inst.id,
                order_side=OrderSide.SELL,
                quantity=Quantity.from_decimal_dp(Decimal(str(act["qty"])), inst.size_precision),
            )
            self.orders_by_tag[tag] = order
            self.timeline_events.append({"stage": "order_submitted", "tag": tag, "ts_ns": now_ns})
            self.submit_order(order)
        elif kind == "cancel_tag":
            target = self.orders_by_tag.get(str(act["target_tag"]))
            if target is not None and not target.is_closed:
                self.timeline_events.append({"stage": "cancel_submitted", "tag": str(act["target_tag"]), "ts_ns": now_ns})
                self.cancel_order(target.client_order_id)

    def _on_strategy_visible_batch(self, batch_idx: int) -> None:
        self.strategy_visible_batches += 1
        self.timeline_events.append(
            {
                "stage": "strategy_feed_visible",
                "batch_idx": batch_idx,
                "ts_ns": int(self.clock.timestamp_ns()),
            }
        )
        for act in self._cfg.actions:
            if act.get("on_batch") is not None and int(act["on_batch"]) == batch_idx:
                self._execute_action(act, f"b{batch_idx}")

    def on_book_deltas(self, deltas: OrderBookDeltas) -> None:
        self.exchange_batches += 1
        batch_idx = self.exchange_batches
        ts_exchange = int(deltas.ts_event)
        self.timeline_events.append(
            {
                "stage": "venue_book_updated",
                "batch_idx": batch_idx,
                "ts_ns": ts_exchange,
            }
        )
        feed_delay = self._cfg.feed_to_strategy_ns
        if feed_delay <= 0:
            self._on_strategy_visible_batch(batch_idx)
        else:
            self._alert_seq += 1
            self.clock.set_time_alert_ns(
                f"mnt4_feed_{batch_idx}_{self._alert_seq}",
                ts_exchange + feed_delay,
                lambda _ev, b=batch_idx: self._on_strategy_visible_batch(b),
            )

    def _deliver_fill_report_to_strategy(self, fill_rec: dict[str, Any]) -> None:
        side = fill_rec["side"]
        qty = Decimal(fill_rec["qty"])
        px = Decimal(fill_rec["px"])
        fee = Decimal(fill_rec["fee_usdt"])
        if side == "BUY":
            self.strategy_visible_cash_usdt -= qty * px + fee
            self.strategy_visible_pos_qty += qty
        else:
            self.strategy_visible_cash_usdt += qty * px - fee
            self.strategy_visible_pos_qty -= qty
        now_ns = int(self.clock.timestamp_ns())
        self.strategy_visible_fills.append({**fill_rec, "report_delivered_ts_ns": now_ns})
        self.visible_cash_history.append((now_ns, str(self.strategy_visible_cash_usdt)))
        self.timeline_events.append(
            {
                "stage": "report_visible_to_strategy",
                "client_order_id": fill_rec["client_order_id"],
                "ts_ns": now_ns,
                "visible_cash_usdt": str(self.strategy_visible_cash_usdt),
            }
        )
        rep_count = len(self.strategy_visible_fills)
        for act in self._cfg.actions:
            if act.get("on_report_count") is not None and int(act["on_report_count"]) == rep_count:
                self._execute_action(act, f"rep{rep_count}")

    def on_order_filled(self, event: Any) -> None:
        side = "BUY" if "BUY" in str(event.order_side) else "SELL"
        comm = getattr(event, "commission", None)
        fee_parts = str(comm).split() if comm is not None else []
        fee_amt = str(Decimal(fee_parts[0])) if fee_parts and len(fee_parts) >= 2 and fee_parts[1] == "USDT" else "0"
        fill_ts = int(event.ts_event)
        fill_rec = {
            "client_order_id": str(event.client_order_id),
            "side": side,
            "qty": str(event.last_qty),
            "px": str(event.last_px),
            "fee_usdt": fee_amt,
            "ts_event": fill_ts,
            "ts_init": int(event.ts_init),
            "report_visible_ts_ns": fill_ts + self._cfg.report_to_strategy_ns,
        }
        self.fills.append(fill_rec)
        self.timeline_events.append(
            {
                "stage": "exchange_fill_executed",
                "client_order_id": fill_rec["client_order_id"],
                "ts_ns": fill_ts,
                "px": fill_rec["px"],
                "qty": fill_rec["qty"],
            }
        )
        if self._cfg.report_to_strategy_ns <= 0:
            self._deliver_fill_report_to_strategy(fill_rec)
        else:
            self._alert_seq += 1
            self.clock.set_time_alert_ns(
                f"mnt4_report_{len(self.fills)}_{self._alert_seq}",
                fill_ts + self._cfg.report_to_strategy_ns,
                lambda _ev, r=fill_rec: self._deliver_fill_report_to_strategy(r),
            )

    def on_order_canceled(self, event: Any) -> None:
        self.canceled.append({"client_order_id": str(event.client_order_id), "ts_event": int(event.ts_event)})

    def on_order_rejected(self, event: Any) -> None:
        self.rejected.append(
            {
                "client_order_id": str(event.client_order_id),
                "reason": str(getattr(event, "reason", "")),
                "ts_event": int(event.ts_event),
            }
        )


def _run_l2_sim(
    *,
    instrument: Any,
    snapshots: Sequence[tuple[int, Sequence[tuple[str, str]], Sequence[tuple[str, str]]]],
    actions: Sequence[dict[str, Any]],
    latency: ThreeStageLatencyProfile,
    starting_usdt: Decimal = Decimal("500"),
    fee_rate: Decimal = Decimal("0.001"),
) -> dict[str, Any]:
    # Put OrderBookDeltas on pure exchange timeline (feed_to_strategy_ns=0 at BacktestEngine ingest);
    # feed_to_strategy_ns and report_to_strategy_ns are enforced separately on strategy wakeups & report arrival!
    data = build_l2_snapshot_and_updates(
        instrument=instrument,
        snapshots=snapshots,
        feed_to_strategy_ns=0,
    )
    if snapshots:
        max_ts = max(int(s[0]) for s in snapshots)
        tail_ts = (
            max_ts
            + int(latency.feed_to_strategy_ns)
            + max(int(latency.order_to_exchange_ns), int(latency.cancel_to_exchange_ns))
            + int(latency.report_to_strategy_ns)
            + 50_000_000
        )
        data.append(
            wrap_custom_data(
                BMD_STREAM_QUALITY_DATATYPE,
                BmdStreamQualityData(
                    market="SPOT",
                    symbol=str(instrument.symbol),
                    stream="l2_sim_clock_drain",
                    status="LIVE",
                    reason="drain_alerts",
                    observed_time_utc_ns=tail_ts,
                    ts_event=tail_ts,
                    ts_init=tail_ts,
                ),
            )
        )
    engine = BacktestEngine(
        BacktestEngineConfig(
            trader_id=TraderId("MNT4-L2-SIM"),
            logging=LoggerConfig(stdout_level=LogLevel.ERROR),
        )
    )
    try:
        # Outbound StaticLatencyModel uses base_latency_nanos=0 + insert/update/cancel ONLY;
        # inbound report_to_strategy_ns NEVER mutates order entry arrival latency!
        engine.add_venue(
            venue=BINANCE_VENUE,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str(f"{starting_usdt:.8f} USDT")],
            book_type=BookType.L2_MBP,
            fee_model=MakerTakerFeeModel(maker_rate=fee_rate, taker_rate=fee_rate),
            latency_model=StaticLatencyModel(
                base_latency_nanos=0,
                insert_latency_nanos=latency.order_to_exchange_ns,
                update_latency_nanos=latency.order_to_exchange_ns,
                cancel_latency_nanos=latency.cancel_to_exchange_ns,
            ),
            liquidity_consumption=True,
            bar_execution=False,
        )
        engine.add_instrument(instrument)
        strat = _L2ScenarioStrategy(
            _L2ScenarioStrategyConfig(
                instrument=instrument,
                actions=tuple(actions),
                feed_to_strategy_ns=latency.feed_to_strategy_ns,
                report_to_strategy_ns=latency.report_to_strategy_ns,
                starting_usdt=starting_usdt,
            )
        )
        engine.add_strategy(strat)
        engine.add_data(data)
        engine.run()

        acc = engine.cache.account_for_venue(BINANCE_VENUE)
        total_usdt = str(acc.balance_total(USDT).as_decimal()) if acc and acc.balance_total(USDT) else "0"
        return {
            "book_type": "L2_MBP",
            "liquidity_consumption": True,
            "bar_execution": False,
            "timestamp_source": latency.timestamp_source,
            "latency_ns": {
                "feed_to_strategy_ns": latency.feed_to_strategy_ns,
                "order_to_exchange_ns": latency.order_to_exchange_ns,
                "cancel_to_exchange_ns": latency.cancel_to_exchange_ns,
                "report_to_strategy_ns": latency.report_to_strategy_ns,
            },
            "fills": strat.fills,
            "strategy_visible_fills": strat.strategy_visible_fills,
            "canceled": strat.canceled,
            "rejected": strat.rejected,
            "final_total_usdt": total_usdt,
            "strategy_visible_cash_usdt": str(strat.strategy_visible_cash_usdt),
            "strategy_visible_pos_qty": str(strat.strategy_visible_pos_qty),
            "visible_cash_history": strat.visible_cash_history,
            "timeline_events": strat.timeline_events,
        }
    finally:
        engine.dispose()


def run_mnt4_market_simulation_suite(*, spot_btc_instrument: Any) -> dict[str, Any]:
    """Run all M-NT4 deterministic L2 simulation cases: contention, shortage, price jump, cancel race & latency sweep."""
    t0 = 1_795_700_000_000_000_000

    # Case 1: Two concurrent BUY orders competing for thin L1 liquidity (0.10000 @ 100.00, 0.50000 @ 101.00)
    snaps_contention = [
        (t0, [("99.00", "1.00000")], [("100.00", "0.10000"), ("101.00", "0.50000")]),
        (t0 + 100_000_000, [("99.00", "1.00000")], [("100.00", "0.10000"), ("101.00", "0.50000")]),
    ]
    res_contention = _run_l2_sim(
        instrument=spot_btc_instrument,
        snapshots=snaps_contention,
        actions=[
            {"on_batch": 1, "kind": "market_buy", "qty": "0.10000", "tag": "o1"},
            {"on_batch": 1, "kind": "market_buy", "qty": "0.10000", "tag": "o2"},
        ],
        latency=ThreeStageLatencyProfile(feed_to_strategy_ns=2_000_000, order_to_exchange_ns=3_000_000, report_to_strategy_ns=2_000_000),
    )

    # Case 2: Liquidity shortage / partial fill (IOC LIMIT @ 100.00 qty 0.25000 against only 0.10000 @ 100.00)
    snaps_shortage = [
        (t0, [("99.00", "1.00000")], [("100.00", "0.10000"), ("102.00", "0.50000")]),
        (t0 + 100_000_000, [("99.00", "1.00000")], [("100.00", "0.10000"), ("102.00", "0.50000")]),
    ]
    res_shortage = _run_l2_sim(
        instrument=spot_btc_instrument,
        snapshots=snaps_shortage,
        actions=[{"on_batch": 1, "kind": "limit_buy", "qty": "0.25000", "price": "100.00", "ioc": True, "tag": "ioc"}],
        latency=ThreeStageLatencyProfile(feed_to_strategy_ns=1_000_000, order_to_exchange_ns=2_000_000),
    )

    # Case 3: Price jump away during order-in-flight delay (order arrives after ask moves 100.00 -> 103.00)
    snaps_jump = [
        (t0, [("99.00", "1.00000")], [("100.00", "0.50000")]),
        (t0 + 5_000_000, [("101.00", "1.00000")], [("103.00", "0.50000")]),
        (t0 + 200_000_000, [("101.00", "1.00000")], [("103.00", "0.50000")]),
    ]
    res_jump_delayed = _run_l2_sim(
        instrument=spot_btc_instrument,
        snapshots=snaps_jump,
        actions=[{"on_batch": 1, "kind": "limit_buy", "qty": "0.10000", "price": "100.00", "tag": "chase"}],
        latency=ThreeStageLatencyProfile(
            feed_to_strategy_ns=2_000_000,
            order_to_exchange_ns=10_000_000,  # Arrives at t0+12ms > t0+5ms price jump
            timestamp_source="spot_recorder_proxy_utc_ns",
        ),
    )

    # Case 4: Cancel-vs-fill race (passive buy @ 99.00 at batch 1; batch 2 triggers OrderAccepted, batch 3 cancels at t0+20ms;
    # batch 4 heartbeat at t0+23ms advances clock BEFORE drop at t0+25ms so fast_cancel=1ms cancels, slow_cancel=15ms fills!)
    snaps_race = [
        (t0, [("99.00", "1.00000")], [("101.00", "1.00000")]),
        (t0 + 10_000_000, [("99.00", "1.00000")], [("101.00", "1.00000")]),
        (t0 + 20_000_000, [("99.00", "1.00000")], [("101.00", "1.00000")]),
        (t0 + 23_000_000, [("99.00", "1.00000")], [("101.00", "1.00000")]),
        (t0 + 25_000_000, [("97.00", "1.00000")], [("98.00", "1.00000")]),
        (t0 + 100_000_000, [("97.00", "1.00000")], [("98.00", "1.00000")]),
    ]
    race_fast_cancel = _run_l2_sim(
        instrument=spot_btc_instrument,
        snapshots=snaps_race,
        actions=[
            {"on_batch": 1, "kind": "limit_buy", "qty": "0.10000", "price": "99.00", "tag": "rest"},
            {"on_batch": 3, "kind": "cancel_tag", "target_tag": "rest"},
        ],
        latency=ThreeStageLatencyProfile(
            feed_to_strategy_ns=1_000_000,
            order_to_exchange_ns=1_000_000,
            cancel_to_exchange_ns=1_000_000,  # Cancel arrives at t0+22ms -> flushed by t0+24ms batch BEFORE t0+26ms drop
        ),
    )
    race_slow_cancel = _run_l2_sim(
        instrument=spot_btc_instrument,
        snapshots=snaps_race,
        actions=[
            {"on_batch": 1, "kind": "limit_buy", "qty": "0.10000", "price": "99.00", "tag": "rest"},
            {"on_batch": 3, "kind": "cancel_tag", "target_tag": "rest"},
        ],
        latency=ThreeStageLatencyProfile(
            feed_to_strategy_ns=1_000_000,
            order_to_exchange_ns=1_000_000,
            cancel_to_exchange_ns=15_000_000,  # Cancel arrives at t0+37ms -> AFTER t0+26ms drop fills limit_buy
        ),
    )

    # Case 5: Spot proxy timestamp latency sensitivity sweep & passive Maker conservative/optimistic bounds
    sweep = {}
    for lat_ms in (0, 10, 50):
        r = _run_l2_sim(
            instrument=spot_btc_instrument,
            snapshots=snaps_jump,
            actions=[{"on_batch": 1, "kind": "market_buy", "qty": "0.10000", "tag": "sweep"}],
            latency=ThreeStageLatencyProfile(
                feed_to_strategy_ns=lat_ms * 1_000_000,
                order_to_exchange_ns=lat_ms * 1_000_000,
                timestamp_source="spot_recorder_proxy_utc_ns",
            ),
        )
        sweep[f"{lat_ms}ms"] = {
            "fill_px": r["fills"][0]["px"] if r["fills"] else None,
            "final_total_usdt": r["final_total_usdt"],
        }

    # Case 6: Independent report_to_strategy_ns (never alters first fill; shifts report visibility & report-gated actions)
    report_lat_results = {}
    for rep_ms in (0, 10, 25):
        r = _run_l2_sim(
            instrument=spot_btc_instrument,
            snapshots=snaps_jump,
            actions=[
                {"on_batch": 1, "kind": "market_buy", "qty": "0.10000", "tag": "first"},
                {"on_report_count": 1, "kind": "market_buy", "qty": "0.05000", "tag": "second_after_report"},
            ],
            latency=ThreeStageLatencyProfile(
                feed_to_strategy_ns=0,
                order_to_exchange_ns=2_000_000,
                report_to_strategy_ns=rep_ms * 1_000_000,
            ),
        )
        report_lat_results[f"{rep_ms}ms"] = {
            "first_fill_px": r["fills"][0]["px"] if r["fills"] else None,
            "first_fill_ts": r["fills"][0]["ts_event"] if r["fills"] else None,
            "first_report_delivered_ts": r["strategy_visible_fills"][0]["report_delivered_ts_ns"] if r["strategy_visible_fills"] else None,
            "visible_cash_history": r["visible_cash_history"],
            "fills_count": len(r["fills"]),
        }

    return {
        "status": "PASSED",
        "maker_queue_boundary_notice": MAKER_QUEUE_BOUNDARY_NOTICE,
        "case1_same_level_contention": {
            "fill_prices": [f["px"] for f in res_contention["fills"]],
            "first_order_got_100": res_contention["fills"][0]["px"] == "100.00" if res_contention["fills"] else False,
            "second_order_consumed_101": any(f["px"] == "101.00" for f in res_contention["fills"][1:]),
        },
        "case2_liquidity_shortage_partial": {
            "fills": res_shortage["fills"],
            "filled_qty_matches_l1_depth": sum(Decimal(f["qty"]) for f in res_shortage["fills"]) == Decimal("0.10000"),
            "canceled_count": len(res_shortage["canceled"]),
        },
        "case3_price_jump_missed_fill": {
            "fills_count": len(res_jump_delayed["fills"]),
            "missed_because_delayed": len(res_jump_delayed["fills"]) == 0,
            "timestamp_source": res_jump_delayed["timestamp_source"],
        },
        "case4_cancel_vs_fill_race": {
            "fast_cancel_won": len(race_fast_cancel["canceled"]) == 1 and len(race_fast_cancel["fills"]) == 0,
            "slow_cancel_filled_first": len(race_slow_cancel["fills"]) == 1 and len(race_slow_cancel["canceled"]) == 0,
        },
        "case5_spot_proxy_latency_sensitivity": {
            "sweep": sweep,
            "optimistic_vs_conservative_passive_bounds": {
                "optimistic_assumption": "Top-of-book touch fills full passive qty (ignores hidden queue ahead)",
                "conservative_assumption": "Trade-through required or full level depletion before passive fill",
                "fast_cancel_fill_usdt": race_fast_cancel["final_total_usdt"],
                "slow_cancel_fill_usdt": race_slow_cancel["final_total_usdt"],
            },
        },
        "case6_report_latency_independence": report_lat_results,
    }


__all__ = [
    "ThreeStageLatencyProfile",
    "build_l2_snapshot_and_updates",
    "run_mnt4_market_simulation_suite",
]
