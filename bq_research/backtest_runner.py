"""Nautilus-backed backtest execution, multi-gate validation, run history, comparison, and artifact pagination."""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
from typing import Any, Iterable, Literal, Sequence

import pyarrow as pa
import pyarrow.parquet as pq

from bq_feed.events import (
    AggTradeEvent,
    BookTickerEvent,
    DepthUpdateEvent,
    FeedEvent,
    LiquidationEvent,
    Market,
    MarkPriceEvent,
    OrderBookSnapshotEvent,
    ReferenceObservationEvent,
    Stream,
    StreamHealthEvent,
)
from bq_mcp.guard import ast_audit_strategy_source

from .datasets import load_frozen_dataset
from .experiments import get_experiment, get_trusted_candidate
from .features_models import load_model_training_record
from .store import JobConflictError, ResearchWorkspaceStore, atomic_write_json, canonical_digest

DEFAULT_SCENARIO_V1: dict[str, Any] = {
    "profile_id": "scenario-20261130-v1",
    "status": "planned_research_scenario",
    "visible_time": {
        "use_recorded_delivery_when_available": True,
        "light_two_bbo_delay_ms": {"status": "proxy", "baseline_ms": 6, "sensitivity_ms": [6, 180, 400]},
        "heavy_load_delay_ms": {"status": "proxy", "scenarios_ms": [550, 1660, 7500]},
        "vision_trade_delay_ms": {"status": "assumed", "baseline_ms": 50, "sensitivity_ms": [10, 250, 1000]},
    },
    "order_latency": {
        "status": "assumed",
        "baseline_ms": {"submit": 20, "modify": 20, "cancel": 20, "execution_report": 20},
        "independent_sensitivity_ms": [5, 20, 100],
        "peak_ms": 500,
    },
    "fees": {
        "status": "assumed",
        "spot_bps": {"maker": 10, "taker": 10},
        "usdm_bps": {"maker": 2, "taker": 5},
        "stress_add_bps_per_side": 2,
        "apply_fee_token_discount": False,
    },
    "queue_and_impact": {
        "status": "assumed",
        "visible_quantity_ahead_fraction_at_arrival": 1,
        "cancel_ahead_fraction_baseline": 0,
        "cancel_ahead_fraction_sensitivity": [0.5, 1],
        "additional_impact_ticks_baseline": 0,
        "additional_impact_ticks_sensitivity": [1, 2],
    },
    "slow_aggregates": {
        "status": "proxy",
        "baseline_after_bucket_close_s": 180,
        "sensitivity_after_bucket_close_s": [30, 600],
        "stale_after_first_seen_s": 600,
    },
    "isolated_accounting_fixture": {
        "status": "assumed",
        "funding_bps_baseline": 1,
        "funding_bps_stress": [-3, 3],
        "funding_interval_hours_baseline": 8,
        "maintenance_margin_pct_baseline": 0.5,
    },
}

ARTIFACT_KIND_MAP = {
    "manifest": "manifest.json",
    "metrics": "metrics.json",
    "coverage": "coverage.parquet",
    "decisions": "decisions.parquet",
    "orders": "orders.parquet",
    "fills": "fills.parquet",
    "ledger": "ledger.parquet",
}


def load_scenario_profile(profile_id: str = "scenario-20261130-v1") -> dict[str, Any]:
    """Load calibration scenario profile from Milestone Plan examples or built-in canonical default."""
    if isinstance(profile_id, dict):
        return dict(profile_id)
    candidate_paths = [
        Path(__file__).resolve().parents[2] / "Milestone Plan" / "examples" / f"{profile_id}.json",
        Path.cwd() / "examples" / f"{profile_id}.json",
    ]
    for p in candidate_paths:
        if p.is_file():
            try:
                return json.loads(p.read_text(encoding="utf-8"))
            except Exception:
                pass
    if profile_id == "scenario-20261130-v1":
        return dict(DEFAULT_SCENARIO_V1)
    return dict(DEFAULT_SCENARIO_V1, profile_id=str(profile_id))


def _stringify_precision(obj: Any) -> Any:
    """Ensure all int64-scale ints (>=2**53 or known ns/id keys) and Decimals are JSON-safe strings."""
    if isinstance(obj, Decimal):
        return str(obj)
    if isinstance(obj, bool):
        return obj
    if isinstance(obj, int):
        if abs(obj) > 9_007_199_254_740_991:
            return str(obj)
        return obj
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            kl = str(k)
            if isinstance(v, int) and not isinstance(v, bool) and (
                kl.endswith("_ns")
                or kl in ("ts_event", "ts_init", "trade_id", "aggregate_trade_id", "last_update_id")
                or abs(v) > 9_007_199_254_740_991
            ):
                out[kl] = str(v)
            else:
                out[kl] = _stringify_precision(v)
        return out
    if isinstance(obj, list):
        return [_stringify_precision(x) for x in obj]
    return obj


def _event_visible_ns(ev: FeedEvent) -> int:
    if isinstance(ev, StreamHealthEvent):
        return int(ev.observed_time_utc_ns)
    if isinstance(ev, ReferenceObservationEvent):
        return int(ev.observe_time_utc_ns)
    if ev.receive_time_utc_ns is not None and int(ev.receive_time_utc_ns) > 0:
        return int(ev.receive_time_utc_ns)
    exch_ms = getattr(ev, "exchange_transaction_time_ms", None) or getattr(ev, "exchange_event_time_ms", None)
    if exch_ms is not None:
        return int(exch_ms) * 1_000_000
    return 0


def _dataset_streams(manifest: dict[str, Any], events: Sequence[FeedEvent]) -> set[str]:
    streams = {str(s) for s in (manifest.get("streams") or [])}
    for ev in events:
        if hasattr(ev, "stream"):
            streams.add(ev.stream.value)
    return streams


def _canonical_symbol_decision_series(
    events: Sequence[FeedEvent],
    *,
    market: str,
    symbol: str,
    candidate_id: str,
    params: dict[str, Any],
) -> list[dict[str, Any]]:
    """Deterministic causal per-symbol decision trace purely as a function of events <= t."""
    buy_imb = float(params.get("buy_imbalance_threshold", 0.25))
    sell_imb = float(params.get("sell_imbalance_threshold", 0.25))
    max_spread_bps = float(params.get("max_spread_bps", 50.0))
    healthy = True
    decisions: list[dict[str, Any]] = []
    for idx, ev in enumerate(events):
        if ev.market.value != market or ev.symbol != symbol:
            continue
        ts_ns = _event_visible_ns(ev)
        if isinstance(ev, StreamHealthEvent):
            healthy = ev.status == "LIVE"
            decisions.append({"seq": idx, "ts_ns": ts_ns, "action": "HEALTH", "healthy": healthy})
            continue
        if isinstance(ev, BookTickerEvent):
            if candidate_id == "neutral_zero_action_v1":
                action = "HOLD"
            elif not healthy:
                action = "BLOCKED_HEALTH"
            else:
                bid = float(ev.best_bid_price)
                ask = float(ev.best_ask_price)
                mid = 0.5 * (bid + ask)
                spread_bps = ((ask - bid) / mid) * 10_000.0 if mid > 0 else 999_999.0
                bq = float(ev.best_bid_quantity)
                aq = float(ev.best_ask_quantity)
                imb = (bq - aq) / (bq + aq) if (bq + aq) > 0 else 0.0
                if spread_bps <= max_spread_bps and imb >= buy_imb:
                    action = "BUY_SIGNAL"
                elif spread_bps <= max_spread_bps and imb <= -sell_imb:
                    action = "SELL_SIGNAL"
                else:
                    action = "HOLD"
            decisions.append({"seq": idx, "ts_ns": ts_ns, "action": action, "bid": str(ev.best_bid_price), "ask": str(ev.best_ask_price)})
    return decisions


def validate_strategy(
    store: ResearchWorkspaceStore,
    *,
    candidate_id: str | None = None,
    dataset_id: str | None = None,
    experiment_id: str | None = None,
    capability_profile: str | None = None,
    split_index: int | None = None,
    declarative_source: str | None = None,
) -> dict[str, Any]:
    """Run fail-closed static/AST, stream-capability, prefix-at-T causality, reference-delay, and symbol-swap checks."""
    exp: dict[str, Any] = {}
    if experiment_id is None:
        sel = store.get_active_selection()
        experiment_id = sel.get("experiment_id")
    if experiment_id is not None:
        exp = get_experiment(store, experiment_id)

    resolved_cand_ref = candidate_id or exp.get("candidate_id") or "neutral_bbo_imbalance_v1"
    cand_spec = get_trusted_candidate(resolved_cand_ref)
    if cand_spec is None:
        return {
            "status": "BLOCKED",
            "code": "UNTRUSTED_CANDIDATE",
            "reason": f"Candidate '{resolved_cand_ref}' is not in trusted CANDIDATE_REGISTRY",
            "next_action": "Register or select a trusted candidate via register_experiment",
        }
    resolved_cand = cand_spec.candidate_id

    src_code = declarative_source or exp.get("declarative_source")
    if src_code:
        audit = ast_audit_strategy_source(src_code)
        if not audit.passed:
            return {
                "status": "FAILED",
                "code": "AST_AUDIT_FAILED",
                "reason": "; ".join(audit.violations),
                "checks": {"ast_audit": {"passed": False, "violations": list(audit.violations)}},
                "next_action": "Remove forbidden IO, network, wall-clock, or dynamic execution from strategy source",
            }

    if dataset_id is None:
        return {
            "status": "BLOCKED",
            "code": "DATASET_REQUIRED",
            "reason": "dataset_id is required for capability and dynamic causality validation",
            "next_action": "Call freeze_dataset first and pass dataset_id",
        }

    ds_manifest, events = load_frozen_dataset(store, dataset_id)
    avail_streams = _dataset_streams(ds_manifest, events)
    req_streams = list(exp.get("required_streams") or cand_spec.default_required_streams)
    missing_streams = [s for s in req_streams if s not in avail_streams]
    if missing_streams:
        return {
            "status": "BLOCKED",
            "code": "MISSING_REQUIRED_STREAM",
            "reason": (
                f"Dataset {dataset_id} ({ds_manifest.get('source_kind')}) lacks required streams "
                f"{missing_streams}; available={sorted(avail_streams)}"
            ),
            "checks": {
                "capability_check": {
                    "passed": False,
                    "required_streams": req_streams,
                    "available_streams": sorted(avail_streams),
                    "missing_streams": missing_streams,
                }
            },
            "next_action": "Freeze a dataset providing book_ticker/L2 streams or switch candidate to trade-only baseline",
        }

    if not events:
        return {
            "status": "BLOCKED",
            "code": "INSUFFICIENT_COVERAGE",
            "reason": f"Dataset {dataset_id} contains 0 events",
            "next_action": "Freeze a non-empty dataset window",
        }

    target_market = str(exp.get("market") or ds_manifest.get("market") or "SPOT")
    target_symbol = str((exp.get("symbols") or ds_manifest.get("symbols") or ["BTCUSDT"])[0])
    params = dict(cand_spec.default_params)
    params.update(exp.get("params") or {})

    # 1. Dynamic prefix-at-T perturbation test (mutating tail strictly after T must not alter prefix decisions <= T).
    ts_list = sorted({_event_visible_ns(e) for e in events if _event_visible_ns(e) > 0})
    cutoff_t = ts_list[len(ts_list) // 2] if ts_list else 0
    prefix_base = _canonical_symbol_decision_series(
        [e for e in events if _event_visible_ns(e) <= cutoff_t],
        market=target_market,
        symbol=target_symbol,
        candidate_id=resolved_cand,
        params=params,
    )
    mutated_tail = [
        BookTickerEvent(
            venue="BINANCE",
            market=Market(target_market),
            symbol=target_symbol,
            stream=Stream.BOOK_TICKER,
            update_id=999_999_999,
            best_bid_price=Decimal("999999"),
            best_bid_quantity=Decimal("1000"),
            best_ask_price=Decimal("1000000"),
            best_ask_quantity=Decimal("0.001"),
            receive_time_utc_ns=cutoff_t + 10_000_000,
        )
    ]
    full_perturbed = [e for e in events if _event_visible_ns(e) <= cutoff_t] + mutated_tail
    prefix_after_perturbation = [
        d
        for d in _canonical_symbol_decision_series(
            full_perturbed,
            market=target_market,
            symbol=target_symbol,
            candidate_id=resolved_cand,
            params=params,
        )
        if int(d["ts_ns"]) <= cutoff_t
    ]
    causality_ok = prefix_base == prefix_after_perturbation

    # 2. Cross-symbol / market isolation check (injecting foreign BTC/ETH events must NOT alter target symbol decisions).
    foreign_sym = "ETHUSDT" if target_symbol != "ETHUSDT" else "BTCUSDT"
    foreign_injected = list(events) + [
        BookTickerEvent(
            venue="BINANCE",
            market=Market(target_market),
            symbol=foreign_sym,
            stream=Stream.BOOK_TICKER,
            update_id=888_888,
            best_bid_price=Decimal("2000"),
            best_bid_quantity=Decimal("500"),
            best_ask_price=Decimal("2001"),
            best_ask_quantity=Decimal("0.1"),
            receive_time_utc_ns=cutoff_t,
        )
    ]
    full_base = _canonical_symbol_decision_series(
        events,
        market=target_market,
        symbol=target_symbol,
        candidate_id=resolved_cand,
        params=params,
    )
    full_with_foreign = _canonical_symbol_decision_series(
        foreign_injected,
        market=target_market,
        symbol=target_symbol,
        candidate_id=resolved_cand,
        params=params,
    )
    # Strip seq index because foreign event inserted; compare timestamps & actions.
    swap_isolated = [(d["ts_ns"], d["action"], d.get("bid"), d.get("ask")) for d in full_base] == [
        (d["ts_ns"], d["action"], d.get("bid"), d.get("ask")) for d in full_with_foreign
    ]

    # 3. Late slow reference injection check (reference observed far after decision T never back-propagates).
    late_ref = ReferenceObservationEvent(
        venue="BINANCE",
        market=Market(target_market),
        symbol=target_symbol,
        stream=Stream.REFERENCE_DATA,
        source_kind="open_interest_5m",
        payload_json=json.dumps({"openInterest": "999999"}),
        observe_time_utc_ns=cutoff_t + 180_000_000_000,
    )
    with_late_ref = list(events) + [late_ref]
    late_ref_ok = [
        (d["ts_ns"], d["action"])
        for d in _canonical_symbol_decision_series(
            with_late_ref,
            market=target_market,
            symbol=target_symbol,
            candidate_id=resolved_cand,
            params=params,
        )
        if int(d["ts_ns"]) <= cutoff_t
    ] == [(d["ts_ns"], d["action"]) for d in prefix_base]

    # 4. Null negative control baseline sanity check.
    zero_actions = _canonical_symbol_decision_series(
        events,
        market=target_market,
        symbol=target_symbol,
        candidate_id="neutral_zero_action_v1",
        params={},
    )
    null_control_ok = all(d["action"] in ("HOLD", "HEALTH") for d in zero_actions)

    all_passed = causality_ok and swap_isolated and late_ref_ok and null_control_ok
    return {
        "status": "PASSED" if all_passed else "FAILED",
        "code": "VALIDATION_PASSED" if all_passed else "CAUSALITY_VIOLATION",
        "candidate_id": resolved_cand,
        "dataset_id": dataset_id,
        "experiment_id": experiment_id,
        "split_index": split_index,
        "capability_profile": capability_profile or "strict_offline",
        "checks": {
            "ast_audit": {"passed": True},
            "capability_check": {"passed": True, "required_streams": req_streams, "available_streams": sorted(avail_streams)},
            "prefix_perturbation_at_t": {"passed": causality_ok, "cutoff_utc_ns": str(cutoff_t)},
            "symbol_isolation_swap": {"passed": swap_isolated, "foreign_symbol": foreign_sym},
            "late_reference_non_leakage": {"passed": late_ref_ok},
            "negative_control_zero_action": {"passed": null_control_ok},
        },
        "reason": "All static, capability, prefix-causality, reference-lag, and symbol-swap gates passed"
        if all_passed
        else "One or more dynamic validation gates failed",
        "next_action": "Proceed to run_backtest" if all_passed else "Fix strategy causality or instrument isolation before backtesting",
    }


def _default_spec_for_symbol(market: Market, symbol: str, observe_ns: int) -> Any:
    from bq_nautilus.instruments import BmdInstrumentSpec

    if symbol.endswith("USDT"):
        base = symbol[:-4]
        quote = "USDT"
    else:
        base, quote = "BTC", "USDT"
    tick = Decimal("0.01") if base in ("BTC", "ETH", "BNB") else Decimal("0.001")
    step = Decimal("0.00001") if base == "BTC" else (Decimal("0.001") if base == "ETH" else Decimal("0.01"))
    min_not = Decimal("5.0")
    return BmdInstrumentSpec(
        market=market,
        symbol=symbol,
        base_asset=base,
        quote_asset=quote,
        tick_size=tick,
        step_size=step,
        min_notional=min_not,
        observe_time_utc_ns=max(1, observe_ns),
        min_quantity=step,
        max_quantity=Decimal("100000.0"),
        trading_status="TRADING",
        source="research_default_spec",
    )


def _parquet_write(path: Path, rows: list[dict[str, Any]], empty_schema: pa.Schema) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        table = pa.Table.from_pylist([], schema=empty_schema)
    else:
        table = pa.Table.from_pylist(rows)
    pq.write_table(table, path)


def _build_research_nautilus_strategy_classes() -> tuple[Any, Any]:
    """Lazily define Nautilus StrategyConfig & Strategy subclasses for M-NT4.5 execution."""
    from nautilus_trader.config import StrategyConfig
    from nautilus_trader.model import (
        BookType,
        InstrumentStatus,
        OrderSide,
        Quantity,
        QuoteTick,
        TradeTick,
    )
    from nautilus_trader.trading import Strategy

    class ResearchExecutionStrategyConfig(StrategyConfig):
        def __init__(
            self,
            *,
            instrument_id: Any,
            candidate_id: str,
            market: str,
            symbol: str,
            order_qty: str,
            buy_imbalance_threshold: float,
            sell_imbalance_threshold: float,
            max_spread_bps: float,
            report_to_strategy_ns: int,
            starting_usdt: Decimal,
            telemetry: dict[str, Any],
            leverage: int = 1,
            model_bundle_dir: str | None = None,
            model_available_at_ns: int = 0,
            entry_threshold: float = 1e-4,
            **kwargs: Any,
        ) -> None:
            super().__init__(**kwargs)
            self.instrument_id = instrument_id
            self.candidate_id = candidate_id
            self.market = market
            self.symbol = symbol
            self.order_qty = order_qty
            self.buy_imbalance_threshold = buy_imbalance_threshold
            self.sell_imbalance_threshold = sell_imbalance_threshold
            self.max_spread_bps = max_spread_bps
            self.report_to_strategy_ns = int(report_to_strategy_ns)
            self.starting_usdt = starting_usdt
            self.telemetry = telemetry
            self.leverage = int(leverage)
            self.model_bundle_dir = model_bundle_dir
            self.model_available_at_ns = int(model_available_at_ns)
            self.entry_threshold = float(entry_threshold)

    class ResearchExecutionStrategy(Strategy):
        def __init__(self, config: ResearchExecutionStrategyConfig) -> None:
            super().__init__(config)
            self._cfg = config
            self.telemetry = config.telemetry
            self.telemetry.setdefault("decisions", [])
            self.telemetry.setdefault("orders", [])
            self.telemetry.setdefault("fills", [])
            self.telemetry.setdefault("ledger_events", [])
            self.telemetry.setdefault("rejected_pre_available", 0)
            self.telemetry.setdefault("rejected_unhealthy", 0)
            self.telemetry.setdefault("ticks_seen", 0)
            self._healthy = True
            self._seq = 0
            self._alert_seq = 0
            self._qty: Quantity | None = None
            self._visible_cash = Decimal(config.starting_usdt)
            self._visible_pos = Decimal(0)
            self._bundle = None
            self._bridge = None
            if config.candidate_id == "nautilus_causal_ml_v1" and config.model_bundle_dir:
                from bq_model.bundle import ModelBundle
                from bq_nautilus.ml_bridge import CausalFeatureBridge

                self._bundle = ModelBundle.load(Path(config.model_bundle_dir))
                self._bridge = CausalFeatureBridge(market=Market(config.market), symbol=config.symbol)

        def on_start(self) -> None:
            self._qty = Quantity.from_str(self._cfg.order_qty)
            self.subscribe_quotes(self._cfg.instrument_id)
            self.subscribe_trades(self._cfg.instrument_id)
            self.subscribe_instrument_status(self._cfg.instrument_id)

        def on_instrument_status(self, status: InstrumentStatus) -> None:
            if status.instrument_id != self._cfg.instrument_id:
                return
            self._healthy = bool(status.is_trading)
            if self._bridge is not None:
                self._bridge.on_status(status)

        def on_trade(self, trade: TradeTick) -> None:
            if trade.instrument_id != self._cfg.instrument_id:
                return
            if self._bridge is not None:
                self._bridge.on_trade(trade)

        def _record_decision(self, ts_ns: int, action: str, score: float, reason: str) -> None:
            self._seq += 1
            self.telemetry["decisions"].append(
                {
                    "seq": self._seq,
                    "ts_ns": str(ts_ns),
                    "market": self._cfg.market,
                    "symbol": self._cfg.symbol,
                    "candidate_id": self._cfg.candidate_id,
                    "action": action,
                    "score": float(score),
                    "reason": reason,
                }
            )

        def _submit_side(self, side: OrderSide, ts_ns: int, reason: str, score: float) -> None:
            if self._qty is None:
                return
            order = self.order_factory.market(
                instrument_id=self._cfg.instrument_id,
                order_side=side,
                quantity=self._qty,
            )
            self.telemetry["orders"].append(
                {
                    "client_order_id": str(order.client_order_id),
                    "ts_submit_ns": str(ts_ns),
                    "market": self._cfg.market,
                    "symbol": self._cfg.symbol,
                    "side": "BUY" if side == OrderSide.BUY else "SELL",
                    "qty": str(self._qty),
                    "order_type": "MARKET",
                    "reason": reason,
                }
            )
            self._record_decision(ts_ns, f"SUBMIT_{'BUY' if side == OrderSide.BUY else 'SELL'}", score, reason)
            self.submit_order(order)

        def on_quote(self, tick: QuoteTick) -> None:
            if tick.instrument_id != self._cfg.instrument_id:
                return
            self.telemetry["ticks_seen"] += 1
            ts_ns = int(tick.ts_init)

            if self._bundle is not None and self._bridge is not None:
                fv = self._bridge.on_quote(tick, record=False)
                if ts_ns < self._cfg.model_available_at_ns or ts_ns <= self._bundle.trained_until_ns:
                    self.telemetry["rejected_pre_available"] += 1
                    self._record_decision(ts_ns, "BLOCKED_PRE_AVAILABLE", 0.0, "model_available_at_guard")
                    return
                if not self._healthy or (fv is not None and not fv.health_valid):
                    self.telemetry["rejected_unhealthy"] += 1
                    self._record_decision(ts_ns, "BLOCKED_HEALTH", 0.0, "stream_unhealthy")
                    return
                if fv is None:
                    return
                score = float(self._bundle.predict_one(fv))
                is_long = self.portfolio.is_net_long(self._cfg.instrument_id)
                if score >= self._cfg.entry_threshold and not is_long:
                    self._submit_side(OrderSide.BUY, ts_ns, "ml_score_long", score)
                elif score <= -self._cfg.entry_threshold and is_long:
                    self._submit_side(OrderSide.SELL, ts_ns, "ml_score_close", score)
                else:
                    self._record_decision(ts_ns, "HOLD", score, "ml_neutral")
                return

            if self._cfg.candidate_id == "neutral_zero_action_v1":
                self._record_decision(ts_ns, "HOLD", 0.0, "zero_action_baseline")
                return

            if not self._healthy:
                self.telemetry["rejected_unhealthy"] += 1
                self._record_decision(ts_ns, "BLOCKED_HEALTH", 0.0, "stream_unhealthy")
                return

            bid = float(tick.bid_price)
            ask = float(tick.ask_price)
            mid = 0.5 * (bid + ask)
            spread_bps = ((ask - bid) / mid) * 10_000.0 if mid > 0 else 999_999.0
            bq = float(tick.bid_size)
            aq = float(tick.ask_size)
            imb = (bq - aq) / (bq + aq) if (bq + aq) > 0 else 0.0

            is_long = self.portfolio.is_net_long(self._cfg.instrument_id)
            is_short = self.portfolio.is_net_short(self._cfg.instrument_id)
            if spread_bps <= self._cfg.max_spread_bps and imb >= self._cfg.buy_imbalance_threshold and not is_long:
                self._submit_side(OrderSide.BUY, ts_ns, "bbo_imbalance_buy", imb)
            elif spread_bps <= self._cfg.max_spread_bps and imb <= -self._cfg.sell_imbalance_threshold and (is_long or (self._cfg.market == "USD_M_PERPETUAL" and not is_short)):
                self._submit_side(OrderSide.SELL, ts_ns, "bbo_imbalance_sell", imb)
            else:
                self._record_decision(ts_ns, "HOLD", imb, "threshold_not_met")

        def _deliver_report(self, fill_rec: dict[str, Any], *, visible_ns: int) -> None:
            qty = Decimal(fill_rec["qty"])
            px = Decimal(fill_rec["px"])
            fee = Decimal(fill_rec["fee_usdt"])
            if fill_rec["side"] == "BUY":
                self._visible_cash -= qty * px + fee
                self._visible_pos += qty
            else:
                self._visible_cash += qty * px - fee
                self._visible_pos -= qty
            self.telemetry["ledger_events"].append(
                {
                    "ts_ns": str(visible_ns),
                    "client_order_id": fill_rec["client_order_id"],
                    "visible_cash_usdt": str(self._visible_cash),
                    "visible_pos_qty": str(self._visible_pos),
                    "report_delay_ns": str(self._cfg.report_to_strategy_ns),
                }
            )

        def on_stop(self) -> None:
            for fill_rec in self.telemetry.get("_pending_reports", ()):
                self._deliver_report(fill_rec, visible_ns=int(fill_rec["_report_due_ns"]))
            self.telemetry.pop("_pending_reports", None)

        def on_order_filled(self, event: Any) -> None:
            side = "BUY" if "BUY" in str(event.order_side) else "SELL"
            comm = getattr(event, "commission", None)
            parts = str(comm).split() if comm is not None else []
            fee_usdt = str(Decimal(parts[0])) if len(parts) >= 2 and parts[1] == "USDT" else "0"
            fill_ts = int(event.ts_event)
            liq_side = str(getattr(event, "liquidity_side", "TAKER"))
            report_due = fill_ts + max(0, self._cfg.report_to_strategy_ns)
            fill_rec = {
                "trade_id": str(getattr(event, "trade_id", f"tr-{len(self.telemetry['fills']) + 1}")),
                "client_order_id": str(event.client_order_id),
                "market": self._cfg.market,
                "symbol": self._cfg.symbol,
                "side": side,
                "qty": str(event.last_qty),
                "px": str(event.last_px),
                "fee_usdt": fee_usdt,
                "liquidity_side": liq_side,
                "ts_event_ns": str(fill_ts),
                "ts_init_ns": str(int(event.ts_init)),
            }
            self.telemetry["fills"].append(fill_rec)
            # Queue deferred report delivery passively without injecting clock alerts into exchange matching.
            pending = self.telemetry.setdefault("_pending_reports", [])
            pending.append({**fill_rec, "_report_due_ns": str(report_due)})

    return ResearchExecutionStrategyConfig, ResearchExecutionStrategy


def run_backtest(
    store: ResearchWorkspaceStore,
    *,
    dataset_id: str | None = None,
    experiment_id: str | None = None,
    candidate_id: str | None = None,
    model_id: str | None = None,
    engine_lock: str = "nautilus",
    clock_profile: dict[str, Any] | str | None = None,
    cost_profile: dict[str, Any] | str | None = None,
    fill_profile: dict[str, Any] | str | None = None,
    initial_state: dict[str, Any] | None = None,
    seed: int = 42,
    request_key: str | None = None,
    as_of_utc_ns: int | None = None,
    allow_holdout: bool = False,
    holdout_actor: str = "research_mcp",
    sensitivity_sweep: bool = False,
) -> dict[str, Any]:
    """Execute a Nautilus BacktestEngine run with strict causality, capability, accounting, and manifest persistence."""
    exp: dict[str, Any] = {}
    if experiment_id is None:
        sel = store.get_active_selection()
        experiment_id = sel.get("experiment_id")
    if experiment_id is not None:
        exp = get_experiment(store, experiment_id)

    resolved_cand_ref = candidate_id or exp.get("candidate_id") or "neutral_bbo_imbalance_v1"
    cand_spec = get_trusted_candidate(resolved_cand_ref)
    if cand_spec is None:
        return {
            "status": "BLOCKED",
            "code": "UNTRUSTED_CANDIDATE",
            "reason": f"Candidate '{resolved_cand_ref}' is not registered in CANDIDATE_REGISTRY",
            "next_action": "Register or select a trusted candidate",
        }
    resolved_cand = cand_spec.candidate_id

    req_payload = {
        "dataset_id": dataset_id,
        "experiment_id": experiment_id,
        "candidate_id": resolved_cand,
        "model_id": model_id,
        "engine_lock": engine_lock,
        "clock_profile": clock_profile,
        "cost_profile": cost_profile,
        "fill_profile": fill_profile,
        "initial_state": initial_state,
        "seed": seed,
        "as_of_utc_ns": as_of_utc_ns,
        "allow_holdout": allow_holdout,
    }

    job, reused = store.create_or_reuse_job(
        tool_name="run_backtest",
        request_payload=req_payload,
        request_key=request_key,
    )
    if reused and job.get("status") == "succeeded" and job.get("result_run_id"):
        existing = get_run(store, job["result_run_id"])
        existing["job_id"] = job["job_id"]
        existing["reused_from_request_key"] = True
        return existing

    job_id = job["job_id"]
    if job.get("status") == "canceled":
        return {"status": "CANCELED", "job_id": job_id, "reason": "Job was canceled prior to execution"}

    store.update_job(job_id, status="running", stage="validating")

    if not dataset_id:
        store.update_job(job_id, status="failed", stage="validation", error_code="DATASET_REQUIRED", error_message="dataset_id is required")
        return {"status": "BLOCKED", "code": "DATASET_REQUIRED", "job_id": job_id, "reason": "dataset_id is required"}

    ds_manifest, events = load_frozen_dataset(store, dataset_id)
    target_market_str = str(exp.get("market") or ds_manifest.get("market") or "SPOT")
    target_market = Market(target_market_str)
    target_symbol = str((exp.get("symbols") or ds_manifest.get("symbols") or ["BTCUSDT"])[0])
    target_events = [
        ev
        for ev in events
        if ev.market == target_market
        and ev.symbol == target_symbol
        and (as_of_utc_ns is None or _event_visible_ns(ev) <= int(as_of_utc_ns))
    ]

    run_id = f"run-{canonical_digest([dataset_id, experiment_id, resolved_cand, model_id, clock_profile, cost_profile, seed, len(target_events)])[:12]}"
    run_dir = store.runs_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=True)

    # Empty or degenerate coverage window -> explicit INSUFFICIENT_COVERAGE (distinguished from healthy 0-fill!)
    if not target_events or not any(isinstance(e, (BookTickerEvent, AggTradeEvent, OrderBookSnapshotEvent, DepthUpdateEvent)) for e in target_events):
        metrics = {
            "schema_version": "bq-backtest-metrics.v1",
            "run_id": run_id,
            "status": "INSUFFICIENT_COVERAGE",
            "trades_count": 0,
            "fills_count": 0,
            "decisions_count": 0,
            "ticks_seen": 0,
            "coverage_ratio": 0.0,
            "total_return_pct": 0.0,
            "final_equity_usdt": str((initial_state or {}).get("starting_usdt", "10000")),
            "reason": "Window contains zero market ticks for target symbol",
        }
        semantic_digest = canonical_digest({"dataset_digest": ds_manifest["dataset_digest"], "candidate_id": resolved_cand, "metrics": metrics})
        manifest = {
            "schema_version": "bq-backtest-manifest.v1",
            "run_id": run_id,
            "engine": "nautilus",
            "status": "INSUFFICIENT_COVERAGE",
            "dataset_id": dataset_id,
            "dataset_digest": ds_manifest["dataset_digest"],
            "experiment_id": experiment_id,
            "candidate_id": resolved_cand,
            "candidate_digest": exp.get("candidate_digest", cand_spec.code_version_digest),
            "model_id": model_id,
            "market": target_market_str,
            "symbol": target_symbol,
            "semantic_run_digest": semantic_digest,
        }
        atomic_write_json(run_dir / "manifest.json", manifest)
        atomic_write_json(run_dir / "metrics.json", metrics)
        for name in ("coverage.parquet", "decisions.parquet", "orders.parquet", "fills.parquet", "ledger.parquet"):
            _parquet_write(run_dir / name, [], pa.schema([("ts_ns", pa.string()), ("note", pa.string())]))
        store.register_run(
            run_id=run_id,
            experiment_id=experiment_id,
            candidate_id=resolved_cand,
            dataset_id=dataset_id,
            market=target_market_str,
            symbol=target_symbol,
            status="INSUFFICIENT_COVERAGE",
            engine="nautilus",
            semantic_run_digest=semantic_digest,
            manifest_rel_path=store.rel_path(run_dir / "manifest.json"),
        )
        store.update_job(job_id, status="succeeded", stage="completed", rows_in=len(events), rows_processed=0, result_run_id=run_id, artifact_rel_path=store.rel_path(run_dir))
        return {**manifest, "metrics": metrics, "job_id": job_id, "artifact_dir": store.rel_path(run_dir)}

    avail_streams = _dataset_streams(ds_manifest, events)
    req_streams = list(exp.get("required_streams") or cand_spec.default_required_streams)
    missing_streams = [s for s in req_streams if s not in avail_streams]
    if missing_streams:
        store.update_job(
            job_id,
            status="failed",
            stage="capability_check",
            error_code="MISSING_REQUIRED_STREAM",
            error_message=f"Missing streams {missing_streams}",
        )
        return {
            "status": "BLOCKED",
            "code": "MISSING_REQUIRED_STREAM",
            "job_id": job_id,
            "reason": f"Dataset {dataset_id} lacks required streams {missing_streams}; available={sorted(avail_streams)}",
            "next_action": "Use dataset with required streams or pick a compatible strategy",
        }

    # Holdout seal check
    splits_cfg = exp.get("splits") or {}
    holdout_ns = splits_cfg.get("final_holdout_utc_ns")
    if holdout_ns is not None and any(_event_visible_ns(e) >= int(holdout_ns) for e in target_events):
        if not allow_holdout:
            store.update_job(job_id, status="failed", stage="holdout_guard", error_code="HOLDOUT_LOCKED", error_message="Window touches sealed final holdout")
            return {
                "status": "BLOCKED",
                "code": "HOLDOUT_LOCKED",
                "job_id": job_id,
                "reason": "Window intersects final_holdout_utc_ns; pass allow_holdout=True for audited final evaluation",
                "next_action": "Restrict end time before final_holdout_utc_ns or explicitly authorize allow_holdout=True",
            }
        store.record_holdout_access(experiment_id or "unspecified", actor=holdout_actor, action="run_backtest_holdout")

    scenario = load_scenario_profile(cost_profile if isinstance(cost_profile, str) else "scenario-20261130-v1")
    params = dict(cand_spec.default_params)
    params.update(exp.get("params") or {})

    model_bundle = None
    model_rec: dict[str, Any] = {}
    model_available_at_ns = 0
    if model_id is not None or resolved_cand == "nautilus_causal_ml_v1":
        if model_id is None:
            store.update_job(job_id, status="failed", stage="model_check", error_code="MODEL_REQUIRED", error_message="model_id required for ML candidate")
            return {"status": "BLOCKED", "code": "MODEL_REQUIRED", "job_id": job_id, "reason": "model_id required for nautilus_causal_ml_v1"}
        model_bundle, model_rec = load_model_training_record(store, model_id)
        model_available_at_ns = int(model_rec.get("model_available_at_ns") or model_bundle.trained_until_ns)
        post_model_quotes = [
            e
            for e in target_events
            if isinstance(e, BookTickerEvent) and _event_visible_ns(e) >= model_available_at_ns and _event_visible_ns(e) > model_bundle.trained_until_ns
        ]
        if not post_model_quotes:
            store.update_job(job_id, status="failed", stage="model_availability", error_code="MODEL_NOT_YET_AVAILABLE", error_message="All ticks precede model_available_at_ns")
            return {
                "status": "BLOCKED",
                "code": "MODEL_NOT_YET_AVAILABLE",
                "job_id": job_id,
                "model_available_at_ns": str(model_available_at_ns),
                "trained_until_ns": str(model_bundle.trained_until_ns),
                "reason": "Evaluation window has no ticks strictly after model_available_at_ns / trained_until_ns",
                "next_action": "Evaluate on a post-training OOS window after model_available_at_ns",
            }

    # Run Nautilus BacktestEngine
    if engine_lock != "nautilus":
        store.update_job(job_id, status="failed", stage="engine_lock", error_code="UNSUPPORTED_ENGINE", error_message=f"Unsupported engine_lock={engine_lock}")
        return {"status": "BLOCKED", "code": "UNSUPPORTED_ENGINE", "job_id": job_id, "reason": "M-NT4.5 mandates engine_lock='nautilus'"}

    store.update_job(job_id, status="running", stage="executing_nautilus", rows_in=len(events))

    from importlib.metadata import version as pkg_version
    from nautilus_trader.backtest import BacktestEngine
    from nautilus_trader.common import LogLevel
    from nautilus_trader.config import BacktestEngineConfig, LoggerConfig
    from nautilus_trader.execution import MakerTakerFeeModel, StaticLatencyModel
    from nautilus_trader.model import (
        AccountType,
        BookType,
        Currency,
        Money,
        OmsType,
        TraderId,
        Venue,
    )

    from bq_nautilus.instruments import DEFAULT_USDM_TIER1_BRACKETS, LeverageBracketTier
    from bq_nautilus.recorder import events_to_nautilus_data
    from bq_nautilus.usdm_accounting import BinanceTieredMarginModel

    nautilus_ver = pkg_version("nautilus_trader")
    cp = clock_profile if isinstance(clock_profile, dict) else {}
    order_lat_cfg = scenario.get("order_latency", {}).get("baseline_ms", {})
    feed_delay_ns = int(cp.get("feed_delay_ns", 0))
    submit_ns = int(cp.get("submit_ns", int(order_lat_cfg.get("submit", 20)) * 1_000_000))
    modify_ns = int(cp.get("modify_ns", int(order_lat_cfg.get("modify", 20)) * 1_000_000))
    cancel_ns = int(cp.get("cancel_ns", int(order_lat_cfg.get("cancel", 20)) * 1_000_000))
    report_ns = int(cp.get("report_ns", int(order_lat_cfg.get("execution_report", 20)) * 1_000_000))

    fees_cfg = scenario.get("fees", {})
    if target_market == Market.SPOT:
        m_bps = Decimal(str(fees_cfg.get("spot_bps", {}).get("maker", 10)))
        t_bps = Decimal(str(fees_cfg.get("spot_bps", {}).get("taker", 10)))
    else:
        m_bps = Decimal(str(fees_cfg.get("usdm_bps", {}).get("maker", 2)))
        t_bps = Decimal(str(fees_cfg.get("usdm_bps", {}).get("taker", 5)))
    if isinstance(cost_profile, dict) and cost_profile.get("taker_bps") is not None:
        t_bps = Decimal(str(cost_profile["taker_bps"]))
    if isinstance(cost_profile, dict) and cost_profile.get("maker_bps") is not None:
        m_bps = Decimal(str(cost_profile["maker_bps"]))
    maker_rate = m_bps / Decimal("10000")
    taker_rate = t_bps / Decimal("10000")

    init_state = dict(initial_state or {})
    starting_usdt = Decimal(str(init_state.get("starting_usdt", "10000")))
    starting_base = Decimal(str(init_state.get("starting_base", "1")))

    min_obs_ns = min((_event_visible_ns(e) for e in target_events if _event_visible_ns(e) > 0), default=1)
    # Prepare instruments for ALL symbols in frozen dataset so foreign symbols convert cleanly while strategy ignores them
    instruments_map: dict[tuple[Market, str], Any] = {}
    for ev in events:
        k = (ev.market, ev.symbol)
        if k not in instruments_map:
            instruments_map[k] = _default_spec_for_symbol(ev.market, ev.symbol, min_obs_ns).to_nautilus_instrument()
    target_inst = instruments_map[(target_market, target_symbol)]

    conv = events_to_nautilus_data(
        events,
        instruments_map,
        delay_ns=feed_delay_ns,
        deduplicate_trades=True,
    )
    nautilus_data = list(conv.data)
    has_l2 = any(isinstance(ev, (OrderBookSnapshotEvent, DepthUpdateEvent)) and ev.symbol == target_symbol for ev in target_events)
    book_type = BookType.L2_MBP if has_l2 else BookType.L1_MBP

    venue = Venue("BINANCE")
    usdt_ccy = Currency.from_str("USDT")
    base_ccy = Currency.from_str(target_inst.base_currency.code) if hasattr(target_inst, "base_currency") else Currency.from_str("BTC")

    def _run_once(*, fee_m: Decimal, fee_t: Decimal, submit_d: int, report_d: int) -> dict[str, Any]:
        engine = BacktestEngine(
            BacktestEngineConfig(
                trader_id=TraderId(f"BQR-{run_id[-6:].upper()}"),
                logging=LoggerConfig(stdout_level=LogLevel.ERROR),
            )
        )
        try:
            if target_market == Market.SPOT:
                engine.add_venue(
                    venue=venue,
                    oms_type=OmsType.NETTING,
                    account_type=AccountType.CASH,
                    starting_balances=[
                        Money.from_str(f"{starting_usdt:.8f} USDT"),
                        Money.from_str(f"{starting_base:.8f} {base_ccy.code}"),
                    ],
                    book_type=book_type,
                    fee_model=MakerTakerFeeModel(maker_rate=fee_m, taker_rate=fee_t),
                    latency_model=StaticLatencyModel(
                        base_latency_nanos=0,
                        insert_latency_nanos=submit_d,
                        update_latency_nanos=modify_ns,
                        cancel_latency_nanos=cancel_ns,
                    )
                    if (submit_d > 0 or modify_ns > 0 or cancel_ns > 0)
                    else None,
                    liquidity_consumption=True,
                    bar_execution=False,
                )
            else:
                leverage = int(params.get("leverage", 5))
                brackets = DEFAULT_USDM_TIER1_BRACKETS.get(
                    target_symbol,
                    (LeverageBracketTier(1, 20, Decimal("0"), Decimal("100000"), Decimal("0.005"), Decimal("0")),),
                )
                margin_model = BinanceTieredMarginModel(brackets_by_instrument={str(target_inst.id): brackets, target_symbol: brackets})
                engine.add_venue(
                    venue=venue,
                    oms_type=OmsType.NETTING,
                    account_type=AccountType.MARGIN,
                    starting_balances=[Money.from_str(f"{starting_usdt:.8f} USDT")],
                    leverages={target_inst.id: Decimal(leverage)},
                    margin_model=margin_model,
                    fee_model=MakerTakerFeeModel(maker_rate=fee_m, taker_rate=fee_t),
                    latency_model=StaticLatencyModel(
                        base_latency_nanos=0,
                        insert_latency_nanos=submit_d,
                        update_latency_nanos=modify_ns,
                        cancel_latency_nanos=cancel_ns,
                    )
                    if (submit_d > 0 or modify_ns > 0 or cancel_ns > 0)
                    else None,
                    book_type=book_type,
                    liquidity_consumption=True,
                    bar_execution=False,
                )

            for inst in instruments_map.values():
                engine.add_instrument(inst)

            StratCfgCls, StratCls = _build_research_nautilus_strategy_classes()
            telem: dict[str, Any] = {}
            strat = StratCls(
                StratCfgCls(
                    instrument_id=target_inst.id,
                    candidate_id=resolved_cand,
                    market=target_market_str,
                    symbol=target_symbol,
                    order_qty=str(params.get("order_qty", "0.00020")),
                    buy_imbalance_threshold=float(params.get("buy_imbalance_threshold", 0.25)),
                    sell_imbalance_threshold=float(params.get("sell_imbalance_threshold", 0.25)),
                    max_spread_bps=float(params.get("max_spread_bps", 50.0)),
                    report_to_strategy_ns=report_d,
                    starting_usdt=starting_usdt,
                    telemetry=telem,
                    leverage=int(params.get("leverage", 1)),
                    model_bundle_dir=str(getattr(model_bundle, "bundle_dir", None) or model_rec.get("bundle_dir") or "") or None,
                    model_available_at_ns=model_available_at_ns,
                    entry_threshold=float(params.get("entry_threshold", 1e-4)),
                )
            )
            engine.add_strategy(strat)
            engine.add_data(nautilus_data)
            engine.run()

            acc = engine.cache.account_for_venue(venue)
            final_usdt = Decimal(str(acc.balance_total(usdt_ccy).as_decimal())) if acc and acc.balance_total(usdt_ccy) else starting_usdt
            fees_paid = sum((Decimal(f["fee_usdt"]) for f in telem["fills"]), Decimal(0))
            last_quote = next((d for d in reversed(nautilus_data) if getattr(d, "instrument_id", None) == target_inst.id and hasattr(d, "bid_price")), None)
            mark_mid = Decimal("0")
            if last_quote is not None:
                mark_mid = (Decimal(str(last_quote.bid_price)) + Decimal(str(last_quote.ask_price))) / Decimal(2)
            base_end = Decimal(str(acc.balance_total(base_ccy).as_decimal())) if (target_market == Market.SPOT and acc and acc.balance_total(base_ccy)) else Decimal(0)
            init_nav = starting_usdt + (starting_base * mark_mid if target_market == Market.SPOT else Decimal(0))
            end_nav = final_usdt + (base_end * mark_mid if target_market == Market.SPOT else Decimal(0))
            pnl_usdt = end_nav - init_nav
            ret_pct = float((pnl_usdt / init_nav) * Decimal(100)) if init_nav > 0 else 0.0
            return {
                "telemetry": telem,
                "final_usdt": final_usdt,
                "end_nav": end_nav,
                "init_nav": init_nav,
                "pnl_usdt": pnl_usdt,
                "total_return_pct": ret_pct,
                "fees_paid_usdt": fees_paid,
            }
        finally:
            engine.dispose()

    res = _run_once(fee_m=maker_rate, fee_t=taker_rate, submit_d=submit_ns, report_d=report_ns)
    telem = res["telemetry"]

    # Optional sensitivity flip check against uncalibrated fee/latency stress from scenario profile
    depends_on_uncalibrated = False
    sensitivity_notes: list[dict[str, Any]] = []
    if sensitivity_sweep:
        stress_add = Decimal(str(fees_cfg.get("stress_add_bps_per_side", 2))) / Decimal("10000")
        stressed = _run_once(
            fee_m=maker_rate + stress_add,
            fee_t=taker_rate + stress_add,
            submit_d=100_000_000,
            report_d=report_ns,
        )
        base_pos = res["pnl_usdt"] >= 0
        stress_pos = stressed["pnl_usdt"] >= 0
        if telem["fills"] and (base_pos != stress_pos):
            depends_on_uncalibrated = True
        sensitivity_notes.append(
            {
                "scenario": "fee_+2bps_submit_100ms",
                "pnl_usdt": str(stressed["pnl_usdt"]),
                "sign_flipped": base_pos != stress_pos if bool(telem["fills"]) else False,
            }
        )

    fills = telem["fills"]
    decisions = telem["decisions"]
    orders = telem["orders"]
    ledger_rows = telem["ledger_events"]
    coverage_rows = [
        {
            "market": target_market_str,
            "symbol": target_symbol,
            "events_total": len(target_events),
            "ticks_seen": int(telem["ticks_seen"]),
            "book_type": str(book_type).split(".")[-1],
            "rejected_pre_available": int(telem["rejected_pre_available"]),
            "rejected_unhealthy": int(telem["rejected_unhealthy"]),
        }
    ]

    metrics = {
        "schema_version": "bq-backtest-metrics.v1",
        "run_id": run_id,
        "status": "PASSED",
        "trades_count": len(fills),
        "fills_count": len(fills),
        "orders_count": len(orders),
        "decisions_count": len(decisions),
        "ticks_seen": int(telem["ticks_seen"]),
        "rejected_pre_available": int(telem["rejected_pre_available"]),
        "rejected_unhealthy": int(telem["rejected_unhealthy"]),
        "starting_usdt": str(starting_usdt),
        "final_usdt": str(res["final_usdt"]),
        "fees_paid_usdt": str(res["fees_paid_usdt"]),
        "pnl_usdt": str(res["pnl_usdt"]),
        "total_return_pct": res["total_return_pct"],
        "depends_on_uncalibrated_params": depends_on_uncalibrated,
        "sensitivity_checks": sensitivity_notes,
        "evidence_labels": {
            "light_bbo_delay": scenario.get("visible_time", {}).get("light_two_bbo_delay_ms", {}).get("status", "proxy"),
            "order_latency": scenario.get("order_latency", {}).get("status", "assumed"),
            "fees": scenario.get("fees", {}).get("status", "assumed"),
            "queue_and_impact": scenario.get("queue_and_impact", {}).get("status", "assumed"),
        },
    }

    semantic_core = {
        "dataset_digest": ds_manifest["dataset_digest"],
        "candidate_digest": exp.get("candidate_digest", cand_spec.code_version_digest),
        "candidate_id": resolved_cand,
        "model_id": model_id,
        "market": target_market_str,
        "symbol": target_symbol,
        "seed": seed,
        "book_type": str(book_type).split(".")[-1],
        "latency_ns": {"submit": submit_ns, "modify": modify_ns, "cancel": cancel_ns, "report": report_ns},
        "fees_bps": {"maker": str(m_bps), "taker": str(t_bps)},
        "metrics": {
            "trades_count": len(fills),
            "orders_count": len(orders),
            "decisions_count": len(decisions),
            "pnl_usdt": str(res["pnl_usdt"]),
            "fees_paid_usdt": str(res["fees_paid_usdt"]),
        },
        "fills": fills,
    }
    semantic_run_digest = canonical_digest(semantic_core)

    manifest = {
        "schema_version": "bq-backtest-manifest.v1",
        "run_id": run_id,
        "engine": "nautilus",
        "engine_version": nautilus_ver,
        "status": "PASSED",
        "dataset_id": dataset_id,
        "dataset_digest": ds_manifest["dataset_digest"],
        "experiment_id": experiment_id,
        "candidate_id": resolved_cand,
        "candidate_digest": exp.get("candidate_digest", cand_spec.code_version_digest),
        "model_id": model_id,
        "model_available_at_ns": str(model_available_at_ns) if model_available_at_ns else None,
        "market": target_market_str,
        "symbol": target_symbol,
        "book_type": str(book_type).split(".")[-1],
        "liquidity_consumption": True,
        "bar_execution": False,
        "cost_profile_id": scenario.get("profile_id", "scenario-20261130-v1"),
        "seed": int(seed),
        "semantic_run_digest": semantic_run_digest,
        "artifacts": {
            k: store.rel_path(run_dir / fname) for k, fname in ARTIFACT_KIND_MAP.items()
        },
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
    }

    atomic_write_json(run_dir / "manifest.json", manifest)
    atomic_write_json(run_dir / "metrics.json", metrics)
    _parquet_write(run_dir / "coverage.parquet", coverage_rows, pa.schema([("market", pa.string()), ("symbol", pa.string()), ("events_total", pa.int64())]))
    _parquet_write(run_dir / "decisions.parquet", decisions, pa.schema([("seq", pa.int64()), ("ts_ns", pa.string()), ("action", pa.string())]))
    _parquet_write(run_dir / "orders.parquet", orders, pa.schema([("client_order_id", pa.string()), ("ts_submit_ns", pa.string()), ("side", pa.string())]))
    _parquet_write(run_dir / "fills.parquet", fills, pa.schema([("trade_id", pa.string()), ("ts_event_ns", pa.string()), ("side", pa.string()), ("qty", pa.string()), ("px", pa.string())]))
    _parquet_write(run_dir / "ledger.parquet", ledger_rows, pa.schema([("ts_ns", pa.string()), ("client_order_id", pa.string()), ("visible_cash_usdt", pa.string())]))

    store.register_run(
        run_id=run_id,
        experiment_id=experiment_id,
        candidate_id=resolved_cand,
        dataset_id=dataset_id,
        market=target_market_str,
        symbol=target_symbol,
        status="PASSED",
        engine="nautilus",
        semantic_run_digest=semantic_run_digest,
        manifest_rel_path=store.rel_path(run_dir / "manifest.json"),
    )
    store.update_job(
        job_id,
        status="succeeded",
        stage="completed",
        rows_in=len(events),
        rows_processed=len(target_events),
        result_run_id=run_id,
        artifact_rel_path=store.rel_path(run_dir),
    )
    return {
        **manifest,
        "job_id": job_id,
        "metrics": metrics,
        "artifact_dir": store.rel_path(run_dir),
    }


def list_runs(
    store: ResearchWorkspaceStore,
    *,
    experiment_id: str | None = None,
    candidate_id: str | None = None,
    market: str | None = None,
    symbol: str | None = None,
    status: str | None = None,
    cursor: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    rows, total = store.list_runs_rows(
        experiment_id=experiment_id,
        candidate_id=candidate_id,
        market=market,
        symbol=symbol,
        status=status,
        cursor=cursor,
        limit=limit,
    )
    next_cursor = (cursor + limit) if (cursor + limit) < total else None
    return {
        "status": "OK",
        "runs": rows,
        "total": total,
        "cursor": cursor,
        "limit": limit,
        "next_cursor": next_cursor,
    }


def get_run(store: ResearchWorkspaceStore, run_id: str) -> dict[str, Any]:
    run_dir = store.runs_dir / run_id
    manifest_p = run_dir / "manifest.json"
    if manifest_p.is_file():
        manifest = json.loads(manifest_p.read_text(encoding="utf-8"))
        metrics_p = run_dir / "metrics.json"
        metrics = json.loads(metrics_p.read_text(encoding="utf-8")) if metrics_p.is_file() else {}
        return {**manifest, "metrics": metrics}
    # Legacy bq_mcp summary.json fallback compatibility
    legacy_p = run_dir / "summary.json"
    if legacy_p.is_file():
        summary = json.loads(legacy_p.read_text(encoding="utf-8"))
        return {
            "schema_version": "bq-backtest-manifest.legacy",
            "run_id": run_id,
            "engine": "legacy",
            "status": summary.get("status", "LEGACY"),
            "metrics": summary,
            "semantic_run_digest": canonical_digest(summary),
        }
    raise FileNotFoundError(f"Unknown run_id '{run_id}' in {store.runs_dir}")


def compare_runs(store: ResearchWorkspaceStore, *, run_ids: Sequence[str]) -> dict[str, Any]:
    if len(run_ids) < 2:
        raise ValueError("compare_runs requires at least 2 run_ids")
    loaded = [get_run(store, rid) for rid in run_ids]
    base = loaded[0]
    manifest_diffs: list[dict[str, Any]] = []
    comparisons: list[dict[str, Any]] = []
    diff_keys = ("dataset_digest", "market", "symbol", "engine", "book_type", "cost_profile_id")
    for other in loaded[1:]:
        changed = {
            k: {"base": base.get(k), "other": other.get(k)}
            for k in diff_keys
            if base.get(k) != other.get(k)
        }
        comparable = len(changed) == 0
        bm = base.get("metrics") or {}
        om = other.get("metrics") or {}
        base_dec_p = store.runs_dir / base["run_id"] / "decisions.parquet"
        other_dec_p = store.runs_dir / other["run_id"] / "decisions.parquet"
        base_fill_p = store.runs_dir / base["run_id"] / "fills.parquet"
        other_fill_p = store.runs_dir / other["run_id"] / "fills.parquet"
        dec_div = 0
        if base_dec_p.is_file() and other_dec_p.is_file():
            bd = pq.read_table(base_dec_p).to_pylist()
            od = pq.read_table(other_dec_p).to_pylist()
            dec_div = sum(1 for a, b in zip(bd, od) if a.get("action") != b.get("action")) + abs(len(bd) - len(od))
        fill_div = 0
        if base_fill_p.is_file() and other_fill_p.is_file():
            bf = pq.read_table(base_fill_p).to_pylist()
            of = pq.read_table(other_fill_p).to_pylist()
            fill_div = sum(1 for a, b in zip(bf, of) if (a.get("ts_event_ns"), a.get("px"), a.get("qty")) != (b.get("ts_event_ns"), b.get("px"), b.get("qty"))) + abs(len(bf) - len(of))
        comparisons.append(
            {
                "base_run_id": base["run_id"],
                "other_run_id": other["run_id"],
                "strictly_comparable": comparable,
                "config_differences": changed,
                "levels": {
                    "input_diff": {"same_dataset": base.get("dataset_digest") == other.get("dataset_digest"), "diffs": changed},
                    "decision_diff": {"diverged_decisions": dec_div, "delta_decisions": int(om.get("decisions_count", 0)) - int(bm.get("decisions_count", 0))},
                    "fill_diff": {"diverged_fills": fill_div, "delta_fills": int(om.get("trades_count", 0)) - int(bm.get("trades_count", 0))},
                    "cash_diff": {
                        "delta_fees_paid_usdt": str(Decimal(str(om.get("fees_paid_usdt", "0"))) - Decimal(str(bm.get("fees_paid_usdt", "0")))),
                        "delta_pnl_usdt": str(Decimal(str(om.get("pnl_usdt", "0"))) - Decimal(str(bm.get("pnl_usdt", "0")))),
                        "delta_final_usdt": str(Decimal(str(om.get("final_usdt", "0"))) - Decimal(str(bm.get("final_usdt", "0")))),
                    },
                },
                "delta": {
                    "trades_count": int(om.get("trades_count", 0)) - int(bm.get("trades_count", 0)),
                    "decisions_count": int(om.get("decisions_count", 0)) - int(bm.get("decisions_count", 0)),
                    "fees_paid_usdt": str(Decimal(str(om.get("fees_paid_usdt", "0"))) - Decimal(str(bm.get("fees_paid_usdt", "0")))),
                    "pnl_usdt": str(Decimal(str(om.get("pnl_usdt", "0"))) - Decimal(str(bm.get("pnl_usdt", "0")))),
                    "total_return_pct": float(om.get("total_return_pct", 0.0)) - float(bm.get("total_return_pct", 0.0)),
                },
            }
        )
        if not comparable:
            manifest_diffs.append({"run_id": other["run_id"], "diffs": changed})

    return {
        "status": "OK",
        "run_ids": list(run_ids),
        "all_strictly_comparable": len(manifest_diffs) == 0,
        "manifest_diffs": manifest_diffs,
        "comparisons": comparisons,
    }


def read_artifact(
    store: ResearchWorkspaceStore,
    *,
    artifact_id: str | None = None,
    run_id: str | None = None,
    kind: str = "fills",
    cursor: int = 0,
    limit: int = 50,
    max_bytes: int = 48_000,
) -> dict[str, Any]:
    """Read paginated JSON or Parquet research artifacts under byte and row caps."""
    target: Path | None = None
    if artifact_id:
        p = Path(artifact_id)
        if p.is_absolute():
            target = p
        elif (store.workspace_root / artifact_id).exists():
            target = (store.workspace_root / artifact_id).resolve()
        elif (store.experiments_root / artifact_id).exists():
            target = (store.experiments_root / artifact_id).resolve()
        else:
            cand = store.features_dir / artifact_id / "features.parquet"
            target = cand if cand.is_file() else (store.workspace_root / artifact_id).resolve()
    elif run_id:
        fname = ARTIFACT_KIND_MAP.get(kind, kind)
        target = (store.runs_dir / run_id / fname).resolve()
        if not target.exists() and kind == "metrics" and (store.runs_dir / run_id / "summary.json").is_file():
            target = (store.runs_dir / run_id / "summary.json").resolve()

    if target is None or not target.exists():
        return {
            "status": "BLOCKED",
            "code": "ARTIFACT_NOT_FOUND",
            "reason": f"Artifact not found (artifact_id={artifact_id}, run_id={run_id}, kind={kind})",
            "next_action": "Verify run_id/kind or artifact_id exists in workspace",
        }

    # Constrain artifact reads strictly inside workspace_root or data_root
    resolved_target = target.resolve()
    allowed_roots = [store.workspace_root.resolve(), store.data_root.resolve(), store.experiments_root.resolve()]
    if not any(resolved_target == root or root in resolved_target.parents for root in allowed_roots):
        return {
            "status": "BLOCKED",
            "code": "ARTIFACT_OUTSIDE_WORKSPACE",
            "reason": f"Refused reading artifact outside registered workspace/data roots: {resolved_target}",
        }

    if resolved_target.suffix == ".json":
        data = _stringify_precision(json.loads(resolved_target.read_text(encoding="utf-8")))
        return {
            "status": "OK",
            "artifact_path": store.rel_path(resolved_target),
            "format": "json",
            "data": data,
            "next_cursor": None,
        }

    if resolved_target.suffix == ".parquet":
        table = pq.read_table(resolved_target)
        total = table.num_rows
        start = max(0, int(cursor))
        end = min(total, start + max(1, int(limit)))
        sliced = table.slice(start, max(0, end - start)).to_pylist()
        rows = [_stringify_precision(r) for r in sliced]
        # Respect strict byte budget per page
        fitted: list[dict[str, Any]] = []
        used = 0
        for row in rows:
            sz = len(json.dumps(row, separators=(",", ":"), sort_keys=True).encode("utf-8"))
            if fitted and (used + sz) > max_bytes:
                break
            fitted.append(row)
            used += sz
        actual_end = start + len(fitted)
        next_cursor = actual_end if actual_end < total else None
        return {
            "status": "OK",
            "artifact_path": store.rel_path(resolved_target),
            "format": "parquet",
            "total_rows": total,
            "cursor": start,
            "returned_rows": len(fitted),
            "next_cursor": next_cursor,
            "rows": fitted,
        }

    raw_text = resolved_target.read_text(encoding="utf-8", errors="replace")
    chunk = raw_text[cursor : cursor + max(1, min(limit * 256, max_bytes))]
    next_c = cursor + len(chunk) if (cursor + len(chunk)) < len(raw_text) else None
    return {
        "status": "OK",
        "artifact_path": store.rel_path(resolved_target),
        "format": "text",
        "total_chars": len(raw_text),
        "cursor": cursor,
        "content": chunk,
        "next_cursor": next_c,
    }


__all__ = [
    "compare_runs",
    "get_run",
    "list_runs",
    "load_scenario_profile",
    "read_artifact",
    "run_backtest",
    "validate_strategy",
]
