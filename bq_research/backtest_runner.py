"""Nautilus-backed backtest execution, shared multi-gate validation, immutable run history, comparison, and artifact pagination."""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import shutil
from typing import Any, Sequence
from uuid import uuid4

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

from .clocks import resolve_event_clock
from .datasets import DatasetIntegrityError, load_frozen_dataset, verify_dataset_strict_eligibility
from .experiments import get_experiment, get_trusted_candidate
from .features_models import load_model_training_record
from .store import (
    JobConflictError,
    ResearchWorkspaceStore,
    RunImmutabilityError,
    atomic_write_json,
    canonical_digest,
)
from .valuation import compute_independent_valuation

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

SUPPORTED_FILL_PROFILE_KEYS: frozenset[str] = frozenset(
    {
        "model",
        "prob_fill_on_limit",
        "prob_slippage",
        "random_seed",
        "additional_impact_ticks",
        "liquidity_consumption",
        "bar_execution",
        "trade_execution",
        "strict_instrument_specs",
    }
)
SUPPORTED_FILL_MODELS: frozenset[str] = frozenset({"default", "best_price", "one_tick_slippage", "probabilistic"})
SUPPORTED_CLOCK_PROFILE_KEYS: frozenset[str] = frozenset(
    {
        "feed_delay_ns",
        "submit_ns",
        "modify_ns",
        "cancel_ns",
        "report_ns",
    }
)
SUPPORTED_CLOCK_PROFILE_STRINGS: frozenset[str] = frozenset(
    {
        "default",
        "scenario-20261130-v1",
        "recorder_receive_utc_ns",
        "strategy_visible",
        "zero_latency",
    }
)
UNHEALTHY_STREAM_STATUSES: frozenset[str] = frozenset({"GAP", "STALE", "DEGRADED", "CLOSED", "STOPPED"})


def load_scenario_profile(profile_id: str | dict[str, Any] = "scenario-20261130-v1") -> dict[str, Any]:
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


def _parse_and_validate_fill_profile(
    fill_profile: dict[str, Any] | str | None,
    *,
    default_seed: int,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Validate fill_profile strictly; return (adopted_config, error_block_dict)."""
    if fill_profile is None:
        raw: dict[str, Any] = {}
    elif isinstance(fill_profile, str):
        if fill_profile in ("scenario-20261130-v1", "default", "l1_l2_liquidity_consumption"):
            raw = {"model": "default"}
        elif fill_profile in SUPPORTED_FILL_MODELS:
            raw = {"model": fill_profile}
        else:
            return None, {
                "status": "BLOCKED",
                "code": "UNSUPPORTED_FILL_PROFILE",
                "reason": f"Unsupported fill_profile string '{fill_profile}'; supported={sorted(SUPPORTED_FILL_MODELS)}",
                "next_action": "Pass a supported fill_profile model or dict with supported keys",
            }
    elif isinstance(fill_profile, dict):
        raw = dict(fill_profile)
    else:
        return None, {
            "status": "BLOCKED",
            "code": "UNSUPPORTED_FILL_PROFILE",
            "reason": f"fill_profile must be dict, string, or None; got {type(fill_profile).__name__}",
        }

    unsupported_keys = sorted(set(raw.keys()) - SUPPORTED_FILL_PROFILE_KEYS)
    if unsupported_keys:
        return None, {
            "status": "BLOCKED",
            "code": "UNSUPPORTED_FILL_PROFILE",
            "unsupported_keys": unsupported_keys,
            "supported_keys": sorted(SUPPORTED_FILL_PROFILE_KEYS),
            "reason": f"Unsupported fill_profile parameter(s): {unsupported_keys}",
            "next_action": "Remove unsupported fill_profile keys or use documented Nautilus fill model options",
        }

    model = str(raw.get("model", "default"))
    if model not in SUPPORTED_FILL_MODELS:
        return None, {
            "status": "BLOCKED",
            "code": "UNSUPPORTED_FILL_PROFILE",
            "reason": f"Unsupported fill model '{model}'; supported={sorted(SUPPORTED_FILL_MODELS)}",
        }

    if raw.get("bar_execution") is True:
        return None, {
            "status": "BLOCKED",
            "code": "UNSUPPORTED_FILL_PROFILE",
            "reason": "bar_execution=True is forbidden for tick/L2 research backtests",
        }
    if raw.get("liquidity_consumption") is False:
        return None, {
            "status": "BLOCKED",
            "code": "UNSUPPORTED_FILL_PROFILE",
            "reason": "liquidity_consumption=False is forbidden in strict research backtests",
        }

    impact_ticks = int(raw.get("additional_impact_ticks", 0))
    if impact_ticks not in (0, 1):
        return None, {
            "status": "BLOCKED",
            "code": "UNSUPPORTED_FILL_PROFILE",
            "unsupported_value": {"additional_impact_ticks": impact_ticks},
            "reason": f"additional_impact_ticks={impact_ticks} is not supported by Nautilus built-in fill models (supported: 0 or 1)",
            "next_action": "Set additional_impact_ticks to 0 or 1 (uses OneTickSlippageFillModel)",
        }
    if impact_ticks == 1 and model == "default":
        model = "one_tick_slippage"

    prob_fill = float(raw.get("prob_fill_on_limit", 1.0))
    prob_slip = float(raw.get("prob_slippage", 0.0))
    if not (0.0 <= prob_fill <= 1.0) or not (0.0 <= prob_slip <= 1.0):
        return None, {
            "status": "BLOCKED",
            "code": "UNSUPPORTED_FILL_PROFILE",
            "reason": f"prob_fill_on_limit ({prob_fill}) and prob_slippage ({prob_slip}) must be in [0.0, 1.0]",
        }

    adopted = {
        "model": model,
        "prob_fill_on_limit": prob_fill,
        "prob_slippage": prob_slip,
        "random_seed": int(raw.get("random_seed", default_seed)),
        "additional_impact_ticks": impact_ticks,
        "liquidity_consumption": True,
        "bar_execution": False,
        "trade_execution": bool(raw.get("trade_execution", True)),
        "strict_instrument_specs": bool(raw.get("strict_instrument_specs", False)),
    }
    return adopted, None


def _parse_and_validate_clock_profile(
    clock_profile: dict[str, Any] | str | None,
    *,
    order_lat_cfg: dict[str, Any],
) -> tuple[dict[str, int] | None, dict[str, Any] | None]:
    """Validate clock_profile strictly; return (adopted_delays_ns, error_block_dict)."""
    defaults = {
        "feed_delay_ns": 0,
        "submit_ns": int(order_lat_cfg.get("submit", 20)) * 1_000_000,
        "modify_ns": int(order_lat_cfg.get("modify", 20)) * 1_000_000,
        "cancel_ns": int(order_lat_cfg.get("cancel", 20)) * 1_000_000,
        "report_ns": int(order_lat_cfg.get("execution_report", 20)) * 1_000_000,
    }
    if clock_profile is None:
        return defaults, None
    if isinstance(clock_profile, str):
        if clock_profile == "zero_latency":
            return {k: 0 for k in defaults}, None
        if clock_profile in SUPPORTED_CLOCK_PROFILE_STRINGS:
            return defaults, None
        return None, {
            "status": "BLOCKED",
            "code": "UNSUPPORTED_CLOCK_PROFILE",
            "unsupported_value": clock_profile,
            "supported_strings": sorted(SUPPORTED_CLOCK_PROFILE_STRINGS),
            "supported_keys": sorted(SUPPORTED_CLOCK_PROFILE_KEYS),
            "reason": (
                f"Unsupported clock_profile string '{clock_profile}'; "
                f"supported={sorted(SUPPORTED_CLOCK_PROFILE_STRINGS)}"
            ),
            "next_action": (
                "Pass a supported clock_profile preset string or dict with keys "
                f"{sorted(SUPPORTED_CLOCK_PROFILE_KEYS)}"
            ),
        }
    if not isinstance(clock_profile, dict):
        return None, {
            "status": "BLOCKED",
            "code": "UNSUPPORTED_CLOCK_PROFILE",
            "supported_keys": sorted(SUPPORTED_CLOCK_PROFILE_KEYS),
            "reason": f"clock_profile must be dict, string, or None; got {type(clock_profile).__name__}",
            "next_action": f"Pass clock_profile dict with keys {sorted(SUPPORTED_CLOCK_PROFILE_KEYS)}",
        }

    unsupported_keys = sorted(set(clock_profile.keys()) - SUPPORTED_CLOCK_PROFILE_KEYS)
    if unsupported_keys:
        return None, {
            "status": "BLOCKED",
            "code": "UNSUPPORTED_CLOCK_PROFILE",
            "unsupported_keys": unsupported_keys,
            "supported_keys": sorted(SUPPORTED_CLOCK_PROFILE_KEYS),
            "reason": f"Unsupported clock_profile parameter(s): {unsupported_keys}",
            "next_action": (
                "Remove unsupported clock_profile keys and use only canonical nanosecond keys: "
                f"{sorted(SUPPORTED_CLOCK_PROFILE_KEYS)}"
            ),
        }

    adopted = dict(defaults)
    for key in sorted(SUPPORTED_CLOCK_PROFILE_KEYS):
        if key not in clock_profile or clock_profile[key] is None:
            continue
        raw_val = clock_profile[key]
        if isinstance(raw_val, bool):
            return None, {
                "status": "BLOCKED",
                "code": "UNSUPPORTED_CLOCK_PROFILE",
                "unsupported_value": {key: raw_val},
                "reason": f"clock_profile.{key} must be a non-negative integer in nanoseconds, got boolean",
                "next_action": f"Set clock_profile.{key} to a non-negative integer (nanoseconds)",
            }
        try:
            parsed = int(raw_val)
            if isinstance(raw_val, float) and not raw_val.is_integer():
                raise ValueError("non-integer float")
        except (TypeError, ValueError):
            return None, {
                "status": "BLOCKED",
                "code": "UNSUPPORTED_CLOCK_PROFILE",
                "unsupported_value": {key: raw_val},
                "reason": f"clock_profile.{key} must be a non-negative integer in nanoseconds, got {raw_val!r}",
                "next_action": f"Set clock_profile.{key} to a non-negative integer (nanoseconds)",
            }
        if parsed < 0:
            return None, {
                "status": "BLOCKED",
                "code": "UNSUPPORTED_CLOCK_PROFILE",
                "unsupported_value": {key: parsed},
                "reason": f"clock_profile.{key} must be >= 0 ns, got {parsed}",
                "next_action": f"Set clock_profile.{key} to a non-negative integer (nanoseconds)",
            }
        adopted[key] = parsed
    return adopted, None


def _instantiate_nautilus_fill_model(adopted_fill: dict[str, Any]) -> Any:
    from nautilus_trader.execution import (
        BestPriceFillModel,
        DefaultFillModel,
        OneTickSlippageFillModel,
        ProbabilisticFillModel,
    )

    model = adopted_fill["model"]
    kwargs = {
        "prob_fill_on_limit": float(adopted_fill["prob_fill_on_limit"]),
        "prob_slippage": float(adopted_fill["prob_slippage"]),
        "random_seed": int(adopted_fill["random_seed"]),
    }
    if model == "one_tick_slippage":
        return OneTickSlippageFillModel(**kwargs)
    if model == "best_price":
        return BestPriceFillModel(**kwargs)
    if model == "probabilistic":
        return ProbabilisticFillModel(**kwargs)
    return DefaultFillModel(**kwargs)


def _prepare_visible_event_stream(
    events: Sequence[FeedEvent],
    *,
    clock_policy: str,
    target_market: Market,
    target_symbol: str,
    declared_symbols: Sequence[str] | None = None,
    as_of_utc_ns: int | None = None,
    feed_delay_ns: int = 0,
    strict_clock: bool = True,
) -> tuple[list[FeedEvent], list[FeedEvent], dict[str, Any]]:
    """Produce a single ordered, visible, cutoff-enforced stream shared by capability, holdout, engine, and valuation.

    Returns ``(all_visible_events, target_visible_events, stream_meta)``.
    - `all_visible_events`: events for declared symbols (including target_symbol) with `visible_ns <= as_of_utc_ns`
      and `(visible_ns + feed_delay_ns) <= as_of_utc_ns` when `as_of_utc_ns` is specified.
    - `target_visible_events`: subset of `all_visible_events` matching `(target_market, target_symbol)`.
    """
    allowed_syms = {target_symbol}
    if declared_symbols:
        allowed_syms.update(str(s) for s in declared_symbols)

    ordered: list[tuple[int, int, FeedEvent]] = []
    skipped_after_cutoff = 0
    skipped_unknown_clock = 0
    skipped_undeclared_symbol = 0
    max_visible_ns: int | None = None
    min_visible_ns: int | None = None

    for idx, ev in enumerate(events):
        if ev.market != target_market or ev.symbol not in allowed_syms:
            skipped_undeclared_symbol += 1
            continue
        clk = resolve_event_clock(ev, clock_policy=clock_policy)
        if clk.visible_ns is None:
            skipped_unknown_clock += 1
            if strict_clock:
                continue
            vis = 0
        else:
            vis = int(clk.visible_ns)
        if as_of_utc_ns is not None:
            cutoff = int(as_of_utc_ns)
            if vis > cutoff or (vis + max(0, int(feed_delay_ns))) > cutoff:
                skipped_after_cutoff += 1
                continue
        ordered.append((vis, idx, ev))
        if max_visible_ns is None or vis > max_visible_ns:
            max_visible_ns = vis
        if min_visible_ns is None or vis < min_visible_ns:
            min_visible_ns = vis

    ordered.sort(key=lambda item: (item[0], item[1]))
    all_visible = [item[2] for item in ordered]
    target_visible = [ev for ev in all_visible if ev.market == target_market and ev.symbol == target_symbol]
    effective_cutoff_ns = int(as_of_utc_ns) if as_of_utc_ns is not None else max_visible_ns

    meta = {
        "clock_policy": clock_policy,
        "declared_symbols": sorted(allowed_syms),
        "all_visible_count": len(all_visible),
        "target_visible_count": len(target_visible),
        "skipped_after_cutoff": skipped_after_cutoff,
        "skipped_unknown_clock": skipped_unknown_clock,
        "skipped_undeclared_symbol": skipped_undeclared_symbol,
        "min_visible_ns": min_visible_ns,
        "max_visible_ns": max_visible_ns,
        "effective_cutoff_ns": effective_cutoff_ns,
    }
    return all_visible, target_visible, meta


def _observed_streams_from_events(events: Sequence[FeedEvent]) -> set[str]:
    """Compute observed non-health market streams strictly from the active visible stream."""
    return {ev.stream.value for ev in events if not isinstance(ev, StreamHealthEvent) and hasattr(ev, "stream")}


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
        source="assumed_research_default_spec",
    )


class MidWindowSpecChangeError(RuntimeError):
    """Raised when an immutable ReferenceObservationEvent spec changes after opening_visible_ns inside a strict single-pass run."""

    def __init__(self, message: str, *, changes: list[dict[str, Any]], timeline: dict[str, list[dict[str, Any]]]) -> None:
        super().__init__(message)
        self.changes = changes
        self.timeline = timeline


def _resolve_instruments_and_brackets(
    visible_events: Sequence[FeedEvent],
    *,
    target_market: Market,
    target_symbol: str,
    clock_policy: str,
    as_of_utc_ns: int | None,
    strict_instrument_specs: bool = False,
    allow_mid_window_spec_change: bool = False,
) -> tuple[dict[tuple[Market, str], Any], dict[tuple[Market, str], Any], Any, dict[str, Any]]:
    """Resolve point-in-time frozen BmdInstrumentSpecs using an immutable `observed_at` timeline.

    Doc 22 §4: Opening instrument initialization uses ONLY specs observed at or before the first
    market event (`opening_visible_ns`), NEVER allowing a later/future spec observation inside the
    window to retroactively govern earlier market ticks. If a later spec observation changes trading
    filters mid-window, strict single-pass runs fail closed with `MidWindowSpecChangeError`.
    """
    from bq_nautilus.instruments import (
        DEFAULT_USDM_TIER1_BRACKETS,
        LeverageBracketTier,
        UnknownInstrumentSpecError,
        bracket_tiers_from_binance_json,
        latest_instrument_spec_as_of,
        spec_from_reference_event,
    )

    ref_obs = [ev for ev in visible_events if isinstance(ev, ReferenceObservationEvent)]
    market_vis_times = [
        vis
        for e in visible_events
        if not isinstance(e, (ReferenceObservationEvent, StreamHealthEvent))
        and (vis := resolve_event_clock(e, clock_policy=clock_policy).visible_ns) is not None
        and vis > 0
    ]
    all_vis_times = [
        vis
        for e in visible_events
        if (vis := resolve_event_clock(e, clock_policy=clock_policy).visible_ns) is not None and vis > 0
    ]
    min_obs_ns = min(all_vis_times, default=1)
    opening_visible_ns = min(market_vis_times, default=min_obs_ns)
    if as_of_utc_ns is not None:
        opening_visible_ns = min(opening_visible_ns, int(as_of_utc_ns))

    keys: set[tuple[Market, str]] = {(target_market, target_symbol)}
    for ev in visible_events:
        keys.add((ev.market, ev.symbol))

    specs_map: dict[tuple[Market, str], Any] = {}
    instruments_map: dict[tuple[Market, str], Any] = {}
    spec_provenance: dict[str, dict[str, Any]] = {}
    spec_timelines: dict[str, list[dict[str, Any]]] = {}
    mid_window_changes: list[dict[str, Any]] = []

    for mkt, sym in sorted(keys, key=lambda x: (x[0].value, x[1])):
        key_label = f"{mkt.value}:{sym}"
        # Build immutable observed_at timeline up to effective_cutoff (as_of_utc_ns)
        timeline_entries: list[tuple[int, Any]] = []
        for ev in ref_obs:
            if ev.market != mkt or ev.symbol != sym or ev.source_kind != "exchange_info":
                continue
            if ev.status != "VALID":
                continue
            vis = resolve_event_clock(ev, clock_policy=clock_policy).visible_ns
            if vis is None or (as_of_utc_ns is not None and vis > int(as_of_utc_ns)):
                continue
            try:
                sp = spec_from_reference_event(ev)
            except Exception:
                continue
            timeline_entries.append((int(vis), sp))
        timeline_entries.sort(key=lambda pair: pair[0])
        spec_timelines[key_label] = [
            {
                "observed_at_ns": str(vis_ns),
                "tick_size": str(sp.tick_size),
                "step_size": str(sp.step_size),
                "min_notional": str(sp.min_notional),
                "trading_status": sp.trading_status,
                "source": sp.source,
            }
            for vis_ns, sp in timeline_entries
        ]

        # Strictly resolve opening spec as of opening_visible_ns (NEVER future cutoff!)
        try:
            spec = latest_instrument_spec_as_of(
                ref_obs,
                market=mkt,
                symbol=sym,
                as_of_utc_ns=opening_visible_ns,
                require_trading=False,
            )
            prov_status = "measured_frozen_spec"
        except UnknownInstrumentSpecError:
            if strict_instrument_specs and (mkt, sym) == (target_market, target_symbol):
                raise
            spec = _default_spec_for_symbol(mkt, sym, opening_visible_ns)
            prov_status = "assumed_default_fixture"

        # Detect any later spec observation within (opening_visible_ns, as_of_utc_ns] that changes rules!
        for vis_ns, later_sp in timeline_entries:
            if vis_ns <= opening_visible_ns:
                continue
            if (
                later_sp.tick_size != spec.tick_size
                or later_sp.step_size != spec.step_size
                or later_sp.min_notional != spec.min_notional
                or later_sp.trading_status != spec.trading_status
            ):
                mid_window_changes.append(
                    {
                        "instrument": key_label,
                        "opening_visible_ns": str(opening_visible_ns),
                        "observed_at_ns": str(vis_ns),
                        "opening_spec": {
                            "tick_size": str(spec.tick_size),
                            "step_size": str(spec.step_size),
                            "min_notional": str(spec.min_notional),
                            "trading_status": spec.trading_status,
                            "source": spec.source,
                        },
                        "later_spec": {
                            "tick_size": str(later_sp.tick_size),
                            "step_size": str(later_sp.step_size),
                            "min_notional": str(later_sp.min_notional),
                            "trading_status": later_sp.trading_status,
                            "source": later_sp.source,
                        },
                    }
                )

        specs_map[(mkt, sym)] = spec
        instruments_map[(mkt, sym)] = spec.to_nautilus_instrument()
        spec_provenance[key_label] = {
            "source": spec.source,
            "status": prov_status,
            "trading_status": spec.trading_status,
            "tick_size": str(spec.tick_size),
            "step_size": str(spec.step_size),
            "min_notional": str(spec.min_notional),
            "observe_time_utc_ns": str(spec.observe_time_utc_ns),
            "opening_visible_ns": str(opening_visible_ns),
            "timeline_count": len(timeline_entries),
            "spec_timeline": spec_timelines[key_label],
        }

    if mid_window_changes and not allow_mid_window_spec_change:
        raise MidWindowSpecChangeError(
            f"Instrument spec changed after opening_visible_ns={opening_visible_ns} ({len(mid_window_changes)} mid-window update(s)); "
            "single-pass Nautilus BacktestEngine cannot apply future rules retroactively to earlier ticks.",
            changes=mid_window_changes,
            timeline=spec_timelines,
        )

    # Resolve USD-M leverage brackets from frozen reference observations if available
    brackets: tuple[LeverageBracketTier, ...] | None = None
    brackets_source = "not_applicable_spot"
    if target_market == Market.USDM:
        latest_bracket_ts = -1
        for ev in ref_obs:
            if ev.market != target_market or ev.symbol != target_symbol or ev.source_kind != "leverage_bracket":
                continue
            if ev.status != "VALID":
                continue
            vis = resolve_event_clock(ev, clock_policy=clock_policy).visible_ns
            if vis is None or (as_of_utc_ns is not None and vis > int(as_of_utc_ns)):
                continue
            if vis >= latest_bracket_ts:
                try:
                    decoded = json.loads(ev.payload_json)
                    if isinstance(decoded, dict):
                        brackets = bracket_tiers_from_binance_json(decoded)
                        latest_bracket_ts = vis
                        brackets_source = "measured_frozen_leverage_bracket"
                except Exception:
                    pass
        if brackets is None:
            if strict_instrument_specs:
                raise UnknownInstrumentSpecError(
                    f"Missing frozen leverage_bracket observation for {target_market.value}:{target_symbol}"
                )
            brackets = DEFAULT_USDM_TIER1_BRACKETS.get(
                target_symbol,
                (LeverageBracketTier(1, 20, Decimal("0"), Decimal("100000"), Decimal("0.005"), Decimal("0")),),
            )
            brackets_source = "assumed_default_tier1_brackets"

    target_spec = specs_map[(target_market, target_symbol)]
    prov = {
        "target_key": f"{target_market.value}:{target_symbol}",
        "target_spec_source": target_spec.source,
        "target_spec_status": spec_provenance[f"{target_market.value}:{target_symbol}"]["status"],
        "target_trading_status": target_spec.trading_status,
        "brackets_source": brackets_source,
        "instruments": spec_provenance,
        "spec_digest": canonical_digest({"instruments": spec_provenance, "brackets_source": brackets_source}),
    }
    return specs_map, instruments_map, brackets, prov


def _parquet_write(path: Path, rows: list[dict[str, Any]], empty_schema: pa.Schema) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        table = pa.Table.from_pylist([], schema=empty_schema)
    else:
        table = pa.Table.from_pylist(rows)
    tmp = path.parent / f".tmp_{path.name}_{uuid4().hex[:8]}"
    pq.write_table(table, tmp)
    tmp.replace(path)


def _build_research_nautilus_strategy_classes() -> tuple[Any, Any]:
    """Lazily define Nautilus StrategyConfig & Strategy subclasses for M-NT4.5 execution."""
    from nautilus_trader.config import StrategyConfig
    from nautilus_trader.model import (
        BookAction,
        BookType,
        CustomData,
        InstrumentStatus,
        MarkPriceUpdate,
        OrderBookDeltas,
        OrderSide,
        Quantity,
        QuoteTick,
        RecordFlag,
        TradeTick,
    )
    from nautilus_trader.trading import Strategy

    from bq_nautilus.custom_data import (
        BMD_LIQUIDATION_DATATYPE,
        BMD_REFERENCE_DATATYPE,
        BMD_STREAM_QUALITY_DATATYPE,
        BmdLiquidationData,
        BmdReferenceData,
        BmdStreamQualityData,
    )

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
            required_streams: tuple[str, ...] = ("book_ticker",),
            dependency_policy: str = "strict_no_gap",
            initial_venue_trading: bool = True,
            eval_start_utc_ns: int | None = None,
            effective_cutoff_ns: int | None = None,
            subscribe_l2: bool = False,
            subscribe_mark_price: bool = False,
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
            self.required_streams = tuple(required_streams)
            self.dependency_policy = str(dependency_policy)
            self.initial_venue_trading = bool(initial_venue_trading)
            self.eval_start_utc_ns = int(eval_start_utc_ns) if eval_start_utc_ns is not None else None
            self.effective_cutoff_ns = int(effective_cutoff_ns) if effective_cutoff_ns is not None else None
            self.subscribe_l2 = bool(subscribe_l2)
            self.subscribe_mark_price = bool(subscribe_mark_price)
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
            self.telemetry.setdefault("pending_reports_after_cutoff", [])
            self.telemetry.setdefault("unhealthy_intervals", [])
            self.telemetry.setdefault("reference_observations_seen", [])
            self.telemetry.setdefault("rejected_pre_available", 0)
            self.telemetry.setdefault("rejected_unhealthy", 0)
            self.telemetry.setdefault("warmup_ticks_seen", 0)
            self.telemetry.setdefault("ticks_seen", 0)
            self.telemetry.setdefault("healthy_ticks_seen", 0)
            self.telemetry.setdefault("exploratory_gap_ticks", 0)

            self._venue_trading = bool(config.initial_venue_trading)
            self._venue_status_reason = "TRADING" if self._venue_trading else "NON_TRADING_SPEC"
            # Per-stream quality state decoupled from InstrumentStatus
            self._stream_healthy: dict[str, bool] = {}
            self._stream_reason: dict[str, str] = {}
            self._stream_generation: dict[str, int | None] = {}
            self._stream_last_seq: dict[str, int] = {}
            self._open_gap_intervals: dict[str, dict[str, Any]] = {}

            self._seq = 0
            self._alert_seq = 0
            self._qty: Quantity | None = None

            # Strict separation of venue real position vs strategy-known (report-delayed) position
            self._venue_pos = Decimal(0)
            self._strategy_visible_cash = Decimal(config.starting_usdt)
            self._strategy_visible_pos = Decimal(0)
            self._inflight_orders: dict[str, tuple[str, Decimal]] = {}
            self._scheduled_reports: dict[str, dict[str, Any]] = {}

            self._bundle = None
            self._bridge = None
            if config.candidate_id == "nautilus_causal_ml_v1" and config.model_bundle_dir:
                from bq_model.bundle import ModelBundle
                from bq_nautilus.ml_bridge import CausalFeatureBridge

                self._bundle = ModelBundle.load(Path(config.model_bundle_dir))
                self._bridge = CausalFeatureBridge(market=Market(config.market), symbol=config.symbol)

        def on_start(self) -> None:
            self._qty = Quantity.from_str(self._cfg.order_qty)
            self.subscribe_data(BMD_STREAM_QUALITY_DATATYPE)
            self.subscribe_data(BMD_REFERENCE_DATATYPE)
            self.subscribe_data(BMD_LIQUIDATION_DATATYPE)
            self.subscribe_quotes(self._cfg.instrument_id)
            self.subscribe_trades(self._cfg.instrument_id)
            self.subscribe_instrument_status(self._cfg.instrument_id)
            if self._cfg.subscribe_l2:
                self.subscribe_book_deltas(self._cfg.instrument_id, BookType.L2_MBP, managed=True)
            if self._cfg.subscribe_mark_price:
                self.subscribe_mark_prices(self._cfg.instrument_id)

        def _check_stream_health_for_decision(self) -> tuple[bool, str]:
            if not self._venue_trading:
                return False, f"venue_not_trading:{self._venue_status_reason}"
            checked = set(self._cfg.required_streams)
            checked.add("book_ticker")
            if self._cfg.subscribe_l2:
                checked.add("diff_depth")
            for strm in sorted(checked):
                if self._stream_healthy.get(strm, True) is False:
                    reason = self._stream_reason.get(strm, "GAP")
                    return False, f"stream_unhealthy:{strm}:{reason}"
            return True, "OK"

        def _close_gap_interval(self, stream: str, ts_ns: int, recovery_reason: str) -> None:
            opened = self._open_gap_intervals.pop(stream, None)
            if opened is not None:
                opened["end_ts_ns"] = str(ts_ns)
                opened["recovered"] = True
                opened["recovery_reason"] = recovery_reason

        def on_data(self, data: Any) -> None:
            payload = data.data if isinstance(data, CustomData) else data
            if isinstance(payload, BmdStreamQualityData):
                if payload.market != self._cfg.market or payload.symbol != self._cfg.symbol:
                    return
                stream = str(payload.stream)
                prev_gen = self._stream_generation.get(stream)
                inc_gen = payload.connection_generation
                if prev_gen is not None and inc_gen is not None and int(inc_gen) < int(prev_gen):
                    # Ignore stale connection generation quality updates
                    return
                if inc_gen is not None:
                    self._stream_generation[stream] = int(inc_gen)
                if payload.delivery_seq:
                    self._stream_last_seq[stream] = max(self._stream_last_seq.get(stream, 0), int(payload.delivery_seq))

                status_u = str(payload.status).upper()
                ts_ns = int(payload.ts_init)
                if status_u in UNHEALTHY_STREAM_STATUSES:
                    self._stream_healthy[stream] = False
                    self._stream_reason[stream] = f"{status_u}:{payload.reason}"
                    if stream not in self._open_gap_intervals:
                        rec = {
                            "market": self._cfg.market,
                            "symbol": self._cfg.symbol,
                            "stream": stream,
                            "status": status_u,
                            "reason": payload.reason,
                            "start_ts_ns": str(ts_ns),
                            "end_ts_ns": None,
                            "recovered": False,
                            "recovery_reason": None,
                            "connection_generation": inc_gen,
                        }
                        self._open_gap_intervals[stream] = rec
                        self.telemetry["unhealthy_intervals"].append(rec)
                elif status_u == "LIVE":
                    self._stream_healthy[stream] = True
                    self._stream_reason[stream] = "OK"
                    self._close_gap_interval(stream, ts_ns, f"LIVE:{payload.reason}")
                if self._bridge is not None:
                    self._bridge.on_stream_quality(payload)
            elif isinstance(payload, BmdReferenceData):
                if payload.market != self._cfg.market or payload.symbol != self._cfg.symbol:
                    return
                self.telemetry["reference_observations_seen"].append(
                    {
                        "source_kind": payload.source_kind,
                        "ts_event_ns": str(payload.ts_event),
                        "ts_init_ns": str(payload.ts_init),
                        "status": payload.status,
                    }
                )
            elif isinstance(payload, BmdLiquidationData):
                if payload.market != self._cfg.market or payload.symbol != self._cfg.symbol:
                    return
                if self._bridge is not None:
                    self._bridge.on_liquidation(payload)

        def on_book_deltas(self, deltas: OrderBookDeltas) -> None:
            if deltas.instrument_id != self._cfg.instrument_id:
                return
            # A valid non-empty snapshot recovery batch (F_SNAPSHOT + ADD) restores L2 diff_depth health
            has_snap_add = any(
                (int(d.flags) & int(RecordFlag.F_SNAPSHOT.value)) != 0 and d.action == BookAction.ADD
                for d in deltas.deltas
            )
            if has_snap_add:
                ts_ns = int(deltas.ts_init)
                for s in ("diff_depth", "orderbook"):
                    if self._stream_healthy.get(s, True) is False:
                        self._stream_healthy[s] = True
                        self._stream_reason[s] = "OK"
                        self._close_gap_interval(s, ts_ns, "valid_snapshot_recovery")

        def on_mark_price(self, mp: MarkPriceUpdate) -> None:
            if mp.instrument_id != self._cfg.instrument_id:
                return
            if self._bridge is not None:
                self._bridge.on_mark_price(mp)

        def on_instrument_status(self, status: InstrumentStatus) -> None:
            if status.instrument_id != self._cfg.instrument_id:
                return
            self._venue_trading = bool(status.is_trading)
            self._venue_status_reason = str(status.reason or ("TRADING" if status.is_trading else "HALT"))
            if self._bridge is not None:
                self._bridge.on_status(status)

        def on_trade(self, trade: TradeTick) -> None:
            if trade.instrument_id != self._cfg.instrument_id:
                return
            if self._bridge is not None:
                self._bridge.on_trade(trade)

        def _inflight_qty(self, side: str) -> Decimal:
            return sum((q for s, q in self._inflight_orders.values() if s == side), Decimal(0))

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
                    "strategy_visible_pos_qty": str(self._strategy_visible_pos),
                    "venue_pos_qty": str(self._venue_pos),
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
            side_str = "BUY" if side == OrderSide.BUY else "SELL"
            cid = str(order.client_order_id)
            self._inflight_orders[cid] = (side_str, Decimal(str(self._qty)))
            self.telemetry["orders"].append(
                {
                    "client_order_id": cid,
                    "ts_submit_ns": str(ts_ns),
                    "market": self._cfg.market,
                    "symbol": self._cfg.symbol,
                    "side": side_str,
                    "qty": str(self._qty),
                    "order_type": "MARKET",
                    "reason": reason,
                    "strategy_visible_pos_qty": str(self._strategy_visible_pos),
                    "venue_pos_qty": str(self._venue_pos),
                }
            )
            self._record_decision(ts_ns, f"SUBMIT_{side_str}", score, reason)
            self.submit_order(order)

        def on_quote(self, tick: QuoteTick) -> None:
            if tick.instrument_id != self._cfg.instrument_id:
                return
            ts_ns = int(tick.ts_init)
            if self._cfg.effective_cutoff_ns is not None and ts_ns > self._cfg.effective_cutoff_ns:
                return

            # Warmup phase: update internal feature/bridge state ONLY, never submit orders or count toward evaluation
            if self._cfg.eval_start_utc_ns is not None and ts_ns < self._cfg.eval_start_utc_ns:
                self.telemetry["warmup_ticks_seen"] += 1
                if self._bridge is not None:
                    self._bridge.on_quote(tick, record=False)
                return

            self.telemetry["ticks_seen"] += 1
            is_healthy, health_reason = self._check_stream_health_for_decision()
            exploratory = self._cfg.dependency_policy.startswith("exploratory")

            if self._bundle is not None and self._bridge is not None:
                fv = self._bridge.on_quote(tick, record=False)
                if ts_ns < self._cfg.model_available_at_ns or ts_ns <= self._bundle.trained_until_ns:
                    self.telemetry["rejected_pre_available"] += 1
                    self._record_decision(ts_ns, "BLOCKED_PRE_AVAILABLE", 0.0, "model_available_at_guard")
                    return
                if (not is_healthy) or (fv is not None and not fv.health_valid):
                    eff_reason = health_reason if not is_healthy else "feature_bridge_unhealthy"
                    if not exploratory:
                        self.telemetry["rejected_unhealthy"] += 1
                        self._record_decision(ts_ns, "BLOCKED_HEALTH", 0.0, eff_reason)
                        return
                    self.telemetry["exploratory_gap_ticks"] += 1
                else:
                    self.telemetry["healthy_ticks_seen"] += 1
                if fv is None:
                    return
                score = float(self._bundle.predict_one(fv))
                strat_is_long = self._strategy_visible_pos > Decimal(0)
                has_inflight_buy = self._inflight_qty("BUY") > Decimal(0)
                has_inflight_sell = self._inflight_qty("SELL") > Decimal(0)
                if score >= self._cfg.entry_threshold and not strat_is_long and not has_inflight_buy:
                    self._submit_side(OrderSide.BUY, ts_ns, "ml_score_long", score)
                elif score <= -self._cfg.entry_threshold and strat_is_long and not has_inflight_sell:
                    self._submit_side(OrderSide.SELL, ts_ns, "ml_score_close", score)
                else:
                    self._record_decision(ts_ns, "HOLD", score, "ml_neutral")
                return

            if not is_healthy:
                if not exploratory:
                    self.telemetry["rejected_unhealthy"] += 1
                    self._record_decision(ts_ns, "BLOCKED_HEALTH", 0.0, health_reason)
                    return
                self.telemetry["exploratory_gap_ticks"] += 1
            else:
                self.telemetry["healthy_ticks_seen"] += 1

            if self._cfg.candidate_id == "neutral_zero_action_v1":
                self._record_decision(ts_ns, "HOLD", 0.0, "zero_action_baseline")
                return

            bid = float(tick.bid_price)
            ask = float(tick.ask_price)
            mid = 0.5 * (bid + ask)
            spread_bps = ((ask - bid) / mid) * 10_000.0 if mid > 0 else 999_999.0
            bq = float(tick.bid_size)
            aq = float(tick.ask_size)
            imb = (bq - aq) / (bq + aq) if (bq + aq) > 0 else 0.0

            # Use strategy-known (report-delayed) position, NOT immediate venue portfolio!
            strat_is_long = self._strategy_visible_pos > Decimal(0)
            strat_is_short = self._strategy_visible_pos < Decimal(0)
            has_inflight_buy = self._inflight_qty("BUY") > Decimal(0)
            has_inflight_sell = self._inflight_qty("SELL") > Decimal(0)

            if (
                spread_bps <= self._cfg.max_spread_bps
                and imb >= self._cfg.buy_imbalance_threshold
                and not strat_is_long
                and not has_inflight_buy
            ):
                self._submit_side(OrderSide.BUY, ts_ns, "bbo_imbalance_buy", imb)
            elif (
                spread_bps <= self._cfg.max_spread_bps
                and imb <= -self._cfg.sell_imbalance_threshold
                and not has_inflight_sell
                and (
                    strat_is_long
                    or (self._cfg.market == "USD_M_PERPETUAL" and not strat_is_short and not has_inflight_buy)
                )
            ):
                self._submit_side(OrderSide.SELL, ts_ns, "bbo_imbalance_sell", imb)
            else:
                self._record_decision(ts_ns, "HOLD", imb, "threshold_not_met")

        def _deliver_report(self, report_key: str, fill_rec: dict[str, Any], *, visible_ns: int) -> None:
            if report_key not in self._scheduled_reports:
                return
            self._scheduled_reports.pop(report_key, None)
            qty = Decimal(fill_rec["qty"])
            px = Decimal(fill_rec["px"])
            fee = Decimal(fill_rec["fee_usdt"])
            cid = fill_rec["client_order_id"]
            if cid in self._inflight_orders:
                s_in, q_in = self._inflight_orders[cid]
                rem = q_in - qty
                if rem <= Decimal(0):
                    self._inflight_orders.pop(cid, None)
                else:
                    self._inflight_orders[cid] = (s_in, rem)
            if fill_rec["side"] == "BUY":
                self._strategy_visible_cash -= qty * px + fee
                self._strategy_visible_pos += qty
            else:
                self._strategy_visible_cash += qty * px - fee
                self._strategy_visible_pos -= qty
            self.telemetry["ledger_events"].append(
                {
                    "ts_ns": str(visible_ns),
                    "client_order_id": cid,
                    "visible_cash_usdt": str(self._strategy_visible_cash),
                    "visible_pos_qty": str(self._strategy_visible_pos),
                    "venue_pos_qty": str(self._venue_pos),
                    "report_delay_ns": str(self._cfg.report_to_strategy_ns),
                }
            )

        def on_order_rejected(self, event: Any) -> None:
            self._inflight_orders.pop(str(event.client_order_id), None)

        def on_order_canceled(self, event: Any) -> None:
            self._inflight_orders.pop(str(event.client_order_id), None)

        def on_stop(self) -> None:
            # Deliver any reports whose due time is <= effective_cutoff_ns; keep reports past cutoff deferred!
            cutoff = self._cfg.effective_cutoff_ns
            for rkey, rec in list(self._scheduled_reports.items()):
                due_ns = int(rec["_report_due_ns"])
                if cutoff is None or due_ns <= cutoff:
                    self._deliver_report(rkey, rec, visible_ns=due_ns)
                else:
                    self._scheduled_reports.pop(rkey, None)
                    self.telemetry["pending_reports_after_cutoff"].append(
                        {
                            "client_order_id": rec["client_order_id"],
                            "fill_ts_ns": rec["ts_event_ns"],
                            "report_due_ns": str(due_ns),
                            "cutoff_ns": str(cutoff),
                        }
                    )

        def on_order_filled(self, event: Any) -> None:
            side = "BUY" if "BUY" in str(event.order_side) else "SELL"
            comm = getattr(event, "commission", None)
            parts = str(comm).split() if comm is not None else []
            fee_usdt = str(Decimal(parts[0])) if len(parts) >= 2 and parts[1] == "USDT" else "0"
            fill_ts = int(event.ts_event)
            qty = Decimal(str(event.last_qty))
            if side == "BUY":
                self._venue_pos += qty
            else:
                self._venue_pos -= qty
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
                "report_due_ns": str(report_due),
            }
            self.telemetry["fills"].append(fill_rec)
            self._alert_seq += 1
            rkey = f"bqr_rep_{self._alert_seq}"
            self._scheduled_reports[rkey] = {**fill_rec, "_report_due_ns": str(report_due)}
            if self._cfg.report_to_strategy_ns <= 0:
                self._deliver_report(rkey, fill_rec, visible_ns=fill_ts)
            elif self._cfg.effective_cutoff_ns is None or report_due <= self._cfg.effective_cutoff_ns:
                self.clock.set_time_alert_ns(
                    rkey,
                    report_due,
                    lambda _ev, k=rkey, r=fill_rec, v=report_due: self._deliver_report(k, r, visible_ns=v),
                )

    return ResearchExecutionStrategyConfig, ResearchExecutionStrategy


def _execute_nautilus_once(
    *,
    visible_events: Sequence[FeedEvent],
    target_events: Sequence[FeedEvent],
    target_market: Market,
    target_symbol: str,
    resolved_cand: str,
    params: dict[str, Any],
    req_streams: Sequence[str],
    clock_policy: str,
    dependency_policy: str,
    starting_usdt: Decimal,
    starting_base: Decimal,
    starting_position_qty: Decimal,
    starting_entry_price: Decimal | None,
    fee_m: Decimal,
    fee_t: Decimal,
    feed_delay_ns: int,
    submit_d: int,
    modify_ns: int,
    cancel_ns: int,
    report_d: int,
    adopted_fill: dict[str, Any],
    specs_map: dict[tuple[Market, str], Any],
    instruments_map: dict[tuple[Market, str], Any],
    brackets: Any,
    trader_suffix: str,
    eval_start_utc_ns: int | None,
    effective_cutoff_ns: int | None,
    model_bundle_dir: str | None = None,
    model_available_at_ns: int = 0,
) -> dict[str, Any]:
    """Shared Nautilus execution kernel used by both validate_strategy and run_backtest."""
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

    from bq_nautilus.recorder import events_to_nautilus_data
    from bq_nautilus.usdm_accounting import BinanceTieredMarginModel

    target_inst = instruments_map[(target_market, target_symbol)]
    target_spec = specs_map[(target_market, target_symbol)]
    conv = events_to_nautilus_data(
        visible_events,
        instruments_map,
        delay_ns=feed_delay_ns,
        deduplicate_trades=True,
    )
    nautilus_data = list(conv.data)
    if effective_cutoff_ns is not None:
        nautilus_data = [d for d in nautilus_data if int(getattr(d, "ts_init", 0)) <= effective_cutoff_ns]

    has_l2 = any(
        isinstance(ev, (OrderBookSnapshotEvent, DepthUpdateEvent)) and ev.symbol == target_symbol
        for ev in target_events
    )
    has_mark = any(isinstance(ev, MarkPriceEvent) and ev.symbol == target_symbol for ev in target_events)
    book_type = BookType.L2_MBP if has_l2 else BookType.L1_MBP
    fill_model = _instantiate_nautilus_fill_model(adopted_fill)

    venue = Venue("BINANCE")
    usdt_ccy = Currency.from_str("USDT")
    base_ccy = Currency.from_str(target_inst.base_currency.code) if hasattr(target_inst, "base_currency") else Currency.from_str("BTC")

    engine = BacktestEngine(
        BacktestEngineConfig(
            trader_id=TraderId(f"BQR-{trader_suffix}"),
            logging=LoggerConfig(stdout_level=LogLevel.ERROR),
        )
    )
    try:
        latency_model = (
            StaticLatencyModel(
                base_latency_nanos=0,
                insert_latency_nanos=submit_d,
                update_latency_nanos=modify_ns,
                cancel_latency_nanos=cancel_ns,
            )
            if (submit_d > 0 or modify_ns > 0 or cancel_ns > 0)
            else None
        )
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
                fill_model=fill_model,
                fee_model=MakerTakerFeeModel(maker_rate=fee_m, taker_rate=fee_t),
                latency_model=latency_model,
                liquidity_consumption=True,
                bar_execution=False,
                trade_execution=bool(adopted_fill.get("trade_execution", True)),
            )
        else:
            leverage = int(params.get("leverage", 5))
            margin_model = BinanceTieredMarginModel(
                brackets_by_instrument={str(target_inst.id): brackets, target_symbol: brackets}
            )
            engine.add_venue(
                venue=venue,
                oms_type=OmsType.NETTING,
                account_type=AccountType.MARGIN,
                starting_balances=[Money.from_str(f"{starting_usdt:.8f} USDT")],
                leverages={target_inst.id: Decimal(leverage)},
                margin_model=margin_model,
                fill_model=fill_model,
                fee_model=MakerTakerFeeModel(maker_rate=fee_m, taker_rate=fee_t),
                latency_model=latency_model,
                book_type=book_type,
                liquidity_consumption=True,
                bar_execution=False,
                trade_execution=bool(adopted_fill.get("trade_execution", True)),
            )

        for inst in instruments_map.values():
            engine.add_instrument(inst)

        StratCfgCls, StratCls = _build_research_nautilus_strategy_classes()
        telem: dict[str, Any] = {}
        strat = StratCls(
            StratCfgCls(
                instrument_id=target_inst.id,
                candidate_id=resolved_cand,
                market=target_market.value,
                symbol=target_symbol,
                order_qty=str(params.get("order_qty", "0.00020")),
                buy_imbalance_threshold=float(params.get("buy_imbalance_threshold", 0.25)),
                sell_imbalance_threshold=float(params.get("sell_imbalance_threshold", 0.25)),
                max_spread_bps=float(params.get("max_spread_bps", 50.0)),
                report_to_strategy_ns=report_d,
                starting_usdt=starting_usdt,
                telemetry=telem,
                required_streams=tuple(req_streams),
                dependency_policy=dependency_policy,
                initial_venue_trading=(str(target_spec.trading_status).upper() == "TRADING"),
                eval_start_utc_ns=eval_start_utc_ns,
                effective_cutoff_ns=effective_cutoff_ns,
                subscribe_l2=has_l2,
                subscribe_mark_price=has_mark,
                leverage=int(params.get("leverage", 1)),
                model_bundle_dir=model_bundle_dir,
                model_available_at_ns=model_available_at_ns,
                entry_threshold=float(params.get("entry_threshold", 1e-4)),
            )
        )
        engine.add_strategy(strat)
        engine.add_data(nautilus_data)
        engine.run()

        acc = engine.cache.account_for_venue(venue)
        engine_final_usdt = (
            Decimal(str(acc.balance_total(usdt_ccy).as_decimal()))
            if (acc and acc.balance_total(usdt_ccy))
            else starting_usdt
        )
        engine_final_base = (
            Decimal(str(acc.balance_total(base_ccy).as_decimal()))
            if (target_market == Market.SPOT and acc and acc.balance_total(base_ccy))
            else None
        )
        eval_events = [
            ev
            for ev in target_events
            if eval_start_utc_ns is None
            or (
                (vis := resolve_event_clock(ev, clock_policy=clock_policy).visible_ns) is not None
                and vis >= eval_start_utc_ns
            )
        ]
        val = compute_independent_valuation(
            market=target_market,
            symbol=target_symbol,
            visible_events=eval_events if eval_events else target_events,
            fills=telem["fills"],
            starting_usdt=starting_usdt,
            starting_base=starting_base,
            engine_final_usdt=engine_final_usdt,
            engine_final_base=engine_final_base,
            clock_policy=clock_policy,
            starting_position_qty=starting_position_qty,
            starting_entry_price=starting_entry_price,
        )
        return {
            "telemetry": telem,
            "valuation": val,
            "book_type": str(book_type).split(".")[-1],
            "nautilus_data_count": len(nautilus_data),
        }
    finally:
        engine.dispose()


def _normalize_trace_for_causality(telem: dict[str, Any], *, cutoff_ns: int | None = None) -> dict[str, Any]:
    """Canonical decision/order/fill trace up to cutoff_ns (excluding ephemeral client_order_id/trade_id)."""
    decs = [
        (d["ts_ns"], d["action"], d["reason"], round(float(d["score"]), 10))
        for d in telem.get("decisions", [])
        if cutoff_ns is None or int(d["ts_ns"]) <= cutoff_ns
    ]
    ords = [
        (o["ts_submit_ns"], o["side"], o["qty"], o["reason"])
        for o in telem.get("orders", [])
        if cutoff_ns is None or int(o["ts_submit_ns"]) <= cutoff_ns
    ]
    fills = [
        (f["ts_event_ns"], f["side"], f["qty"], f["px"], f["fee_usdt"])
        for f in telem.get("fills", [])
        if cutoff_ns is None or int(f["ts_event_ns"]) <= cutoff_ns
    ]
    return {"decisions": decs, "orders": ords, "fills": fills}


def _positive_control_leaky_probe(
    events: Sequence[FeedEvent],
    *,
    market: Market,
    symbol: str,
    cutoff_ns: int,
    clock_policy: str,
) -> list[tuple[int, str]]:
    """Intentional lookahead/late-reference leaky probe used as positive control in validate_strategy.

    Reads the maximum future/late price or reference value across the ENTIRE stream (including > cutoff_ns)
    to make decisions at <= cutoff_ns, verifying that our prefix/late-reference comparator catches leaks!
    """
    future_ref_bias = 0.0
    max_future_bid = Decimal(0)
    for ev in events:
        if ev.market != market or ev.symbol != symbol:
            continue
        if isinstance(ev, BookTickerEvent) and Decimal(ev.best_bid_price) > max_future_bid:
            max_future_bid = Decimal(ev.best_bid_price)
        elif isinstance(ev, ReferenceObservationEvent):
            try:
                p = json.loads(ev.payload_json or "{}")
                if "openInterest" in p:
                    future_ref_bias += float(p["openInterest"])
            except Exception:
                pass
    out: list[tuple[int, str]] = []
    for ev in events:
        if ev.market != market or ev.symbol != symbol or not isinstance(ev, BookTickerEvent):
            continue
        vis = resolve_event_clock(ev, clock_policy=clock_policy).visible_ns
        if vis is None or vis > cutoff_ns:
            continue
        if future_ref_bias > 0.0:
            action = "LEAK_REF_BUY"
        elif max_future_bid > Decimal(ev.best_bid_price) * Decimal("2"):
            action = "LEAK_FUTURE_BUY"
        else:
            action = "HOLD"
        out.append((vis, action))
    return out


def _resolve_execution_context(
    store: ResearchWorkspaceStore,
    *,
    dataset_id: str | None,
    experiment_id: str | None,
    candidate_id: str | None,
    model_id: str | None,
    engine_lock: str,
    clock_profile: dict[str, Any] | str | None,
    cost_profile: dict[str, Any] | str | None,
    fill_profile: dict[str, Any] | str | None,
    initial_state: dict[str, Any] | None,
    seed: int,
    as_of_utc_ns: int | None,
    declarative_source: str | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Shared input resolution, integrity, capability, model, spec, and fill validation for validate & backtest."""
    exp: dict[str, Any] = {}
    if experiment_id is None:
        sel = store.get_active_selection()
        experiment_id = sel.get("active_experiment_id") or sel.get("experiment_id")
    if experiment_id is not None:
        exp = get_experiment(store, experiment_id)

    resolved_cand_ref = candidate_id or exp.get("candidate_id") or "neutral_bbo_imbalance_v1"
    cand_spec = get_trusted_candidate(resolved_cand_ref)
    if cand_spec is None:
        return None, {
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
            return None, {
                "status": "FAILED",
                "code": "AST_AUDIT_FAILED",
                "reason": "; ".join(audit.violations),
                "checks": {"ast_audit": {"passed": False, "violations": list(audit.violations)}},
                "next_action": "Remove forbidden IO, network, wall-clock, or dynamic execution from strategy source",
            }

    if engine_lock != "nautilus":
        return None, {
            "status": "BLOCKED",
            "code": "UNSUPPORTED_ENGINE",
            "reason": f"M-NT4.5 mandates engine_lock='nautilus', got '{engine_lock}'",
        }

    adopted_fill, fill_err = _parse_and_validate_fill_profile(fill_profile, default_seed=seed)
    if fill_err is not None:
        return None, fill_err
    assert adopted_fill is not None

    if not dataset_id:
        return None, {
            "status": "BLOCKED",
            "code": "DATASET_REQUIRED",
            "reason": "dataset_id is required for capability, validation, and backtest execution",
            "next_action": "Call freeze_dataset first and pass dataset_id",
        }

    try:
        ds_manifest, events = load_frozen_dataset(store, dataset_id, verify_integrity=True)
    except DatasetIntegrityError as exc:
        return None, {
            "status": "BLOCKED",
            "code": "FROZEN_DATASET_TAMPERED",
            "reason": str(exc),
            "next_action": "Re-freeze immutable dataset from verified raw source",
        }

    clock_policy = str(ds_manifest.get("clock_policy") or "recorder_receive_utc_ns")
    dependency_policy = str(ds_manifest.get("dependency_policy") or "strict_no_gap")
    exploratory_policy = dependency_policy.startswith("exploratory") or dependency_policy == "allow_partial"
    strict_clock = not exploratory_policy
    gate_err = verify_dataset_strict_eligibility(
        ds_manifest,
        strict_clock=strict_clock,
        allow_partial=exploratory_policy,
    )
    if gate_err is not None:
        return None, gate_err
    target_market_str = str(exp.get("market") or ds_manifest.get("market") or "SPOT")
    target_market = Market(target_market_str)
    declared_syms = list(
        exp.get("symbols")
        or ds_manifest.get("requested_symbols")
        or ds_manifest.get("observed_symbols")
        or ["BTCUSDT"]
    )
    target_symbol = str(declared_syms[0])

    scenario = load_scenario_profile(cost_profile if isinstance(cost_profile, str) else "scenario-20261130-v1")
    order_lat_cfg = scenario.get("order_latency", {}).get("baseline_ms", {})
    adopted_clock, clock_err = _parse_and_validate_clock_profile(clock_profile, order_lat_cfg=order_lat_cfg)
    if clock_err is not None:
        return None, clock_err
    assert adopted_clock is not None
    feed_delay_ns = adopted_clock["feed_delay_ns"]
    submit_ns = adopted_clock["submit_ns"]
    modify_ns = adopted_clock["modify_ns"]
    cancel_ns = adopted_clock["cancel_ns"]
    report_ns = adopted_clock["report_ns"]

    visible_events, target_events, stream_meta = _prepare_visible_event_stream(
        events,
        clock_policy=clock_policy,
        target_market=target_market,
        target_symbol=target_symbol,
        declared_symbols=declared_syms,
        as_of_utc_ns=as_of_utc_ns,
        feed_delay_ns=feed_delay_ns,
        strict_clock=strict_clock,
    )

    # Warmup separation: if dataset was frozen with warmup_ns > 0 and start_utc_ns is set,
    # events before start_utc_ns warm up state only without submitting evaluation orders.
    ds_start_ns = int(ds_manifest["start_utc_ns"]) if ds_manifest.get("start_utc_ns") is not None else None
    ds_warmup_ns = int(ds_manifest.get("warmup_ns") or 0)
    eval_start_utc_ns = ds_start_ns if (ds_start_ns is not None and ds_warmup_ns > 0) else None

    avail_streams = _observed_streams_from_events(visible_events)
    req_streams = list(exp.get("required_streams") or cand_spec.default_required_streams)
    missing_streams = [s for s in req_streams if s not in avail_streams]
    has_market_ticks = any(
        isinstance(e, (BookTickerEvent, AggTradeEvent, OrderBookSnapshotEvent, DepthUpdateEvent))
        for e in target_events
    )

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

    init_state = dict(initial_state or {})
    starting_usdt = Decimal(str(init_state.get("starting_usdt", "10000")))
    starting_base = Decimal(str(init_state.get("starting_base", "1")))
    starting_pos_qty = Decimal(str(init_state.get("starting_position_qty", "0")))
    starting_entry_px = (
        Decimal(str(init_state["starting_entry_price"]))
        if init_state.get("starting_entry_price") is not None
        else None
    )

    params = dict(cand_spec.default_params)
    params.update(exp.get("params") or {})

    model_bundle = None
    model_rec: dict[str, Any] = {}
    model_available_at_ns = 0
    model_block: dict[str, Any] | None = None
    if model_id is not None or resolved_cand == "nautilus_causal_ml_v1":
        if model_id is None:
            model_block = {
                "status": "BLOCKED",
                "code": "MODEL_REQUIRED",
                "reason": "model_id required for nautilus_causal_ml_v1",
                "next_action": "Train a walk-forward model via train_model and pass model_id",
            }
        else:
            try:
                model_bundle, model_rec = load_model_training_record(store, model_id)
            except (FileNotFoundError, ValueError) as exc:
                model_block = {
                    "status": "BLOCKED",
                    "code": "MODEL_RESOLUTION_ERROR",
                    "model_id": model_id,
                    "reason": str(exc),
                    "next_action": "Train a clean attempt via train_model and pass its immutable attempt_id",
                }
            else:
                if (not exploratory_policy) and (
                    model_rec.get("promotable") is False
                    or model_rec.get("diagnostic_only") is True
                    or str(model_rec.get("status", "")).upper() == "INSUFFICIENT"
                    or getattr(model_bundle.metadata, "diagnostic_only", False)
                ):
                    model_block = {
                        "status": "BLOCKED",
                        "code": "NON_PROMOTABLE_MODEL",
                        "model_id": model_id,
                        "model_status": model_rec.get("status", model_bundle.metadata.status),
                        "folds_evaluated": model_rec.get("folds_evaluated"),
                        "reason": "Model attempt is non-promotable / diagnostic-only (e.g. 0 folds or partial coverage) and cannot pass strict validation/backtest",
                        "next_action": "Train a promotable walk-forward model with valid OOS folds on complete data",
                    }
                else:
                    model_available_at_ns = int(model_rec.get("model_available_at_ns") or model_bundle.trained_until_ns)
                    post_model_quotes = [
                        e
                        for e in target_events
                        if isinstance(e, BookTickerEvent)
                        and (vis := resolve_event_clock(e, clock_policy=clock_policy).visible_ns) is not None
                        and vis >= model_available_at_ns
                        and vis > model_bundle.trained_until_ns
                    ]
                    if not post_model_quotes:
                        model_block = {
                            "status": "BLOCKED",
                            "code": "MODEL_NOT_YET_AVAILABLE",
                            "model_available_at_ns": str(model_available_at_ns),
                            "trained_until_ns": str(model_bundle.trained_until_ns),
                            "reason": "Evaluation window has no ticks strictly after model_available_at_ns / trained_until_ns",
                            "next_action": "Evaluate on a post-training OOS window after model_available_at_ns",
                        }

    return {
        "exp": exp,
        "experiment_id": experiment_id,
        "cand_spec": cand_spec,
        "resolved_cand": resolved_cand,
        "dataset_id": dataset_id,
        "ds_manifest": ds_manifest,
        "raw_events": events,
        "visible_events": visible_events,
        "target_events": target_events,
        "stream_meta": stream_meta,
        "has_market_ticks": has_market_ticks,
        "avail_streams": avail_streams,
        "req_streams": req_streams,
        "missing_streams": missing_streams,
        "clock_policy": clock_policy,
        "dependency_policy": dependency_policy,
        "target_market": target_market,
        "target_market_str": target_market_str,
        "declared_symbols": declared_syms,
        "target_symbol": target_symbol,
        "eval_start_utc_ns": eval_start_utc_ns,
        "ds_warmup_ns": ds_warmup_ns,
        "scenario": scenario,
        "feed_delay_ns": feed_delay_ns,
        "submit_ns": submit_ns,
        "modify_ns": modify_ns,
        "cancel_ns": cancel_ns,
        "report_ns": report_ns,
        "maker_bps": m_bps,
        "taker_bps": t_bps,
        "maker_rate": m_bps / Decimal("10000"),
        "taker_rate": t_bps / Decimal("10000"),
        "adopted_fill": adopted_fill,
        "starting_usdt": starting_usdt,
        "starting_base": starting_base,
        "starting_position_qty": starting_pos_qty,
        "starting_entry_price": starting_entry_px,
        "params": params,
        "model_id": model_id,
        "model_bundle": model_bundle,
        "model_rec": model_rec,
        "model_available_at_ns": model_available_at_ns,
        "model_block": model_block,
        "seed": int(seed),
        "as_of_utc_ns": as_of_utc_ns,
    }, None


def validate_strategy(
    store: ResearchWorkspaceStore,
    *,
    candidate_id: str | None = None,
    dataset_id: str | None = None,
    experiment_id: str | None = None,
    model_id: str | None = None,
    capability_profile: str | None = None,
    split_index: int | None = None,
    declarative_source: str | None = None,
    clock_profile: dict[str, Any] | str | None = None,
    cost_profile: dict[str, Any] | str | None = "scenario-20261130-v1",
    fill_profile: dict[str, Any] | str | None = None,
    initial_state: dict[str, Any] | None = None,
    as_of_utc_ns: int | None = None,
    seed: int = 42,
) -> dict[str, Any]:
    """Run fail-closed static, capability, model, and shared-engine dynamic causality checks + positive control."""
    ctx, err = _resolve_execution_context(
        store,
        dataset_id=dataset_id,
        experiment_id=experiment_id,
        candidate_id=candidate_id,
        model_id=model_id,
        engine_lock="nautilus",
        clock_profile=clock_profile,
        cost_profile=cost_profile,
        fill_profile=fill_profile,
        initial_state=initial_state,
        seed=seed,
        as_of_utc_ns=as_of_utc_ns,
        declarative_source=declarative_source,
    )
    if err is not None:
        return err
    assert ctx is not None

    if ctx["missing_streams"]:
        return {
            "status": "BLOCKED",
            "code": "MISSING_REQUIRED_STREAM",
            "reason": (
                f"Dataset {ctx['dataset_id']} ({ctx['ds_manifest'].get('source_kind')}) lacks required streams "
                f"{ctx['missing_streams']}; available={sorted(ctx['avail_streams'])}"
            ),
            "checks": {
                "capability_check": {
                    "passed": False,
                    "required_streams": ctx["req_streams"],
                    "available_streams": sorted(ctx["avail_streams"]),
                    "missing_streams": ctx["missing_streams"],
                }
            },
            "next_action": "Freeze a dataset providing required streams or switch candidate to compatible baseline",
        }

    if not ctx["has_market_ticks"]:
        return {
            "status": "BLOCKED",
            "code": "INSUFFICIENT_COVERAGE",
            "reason": f"Dataset {ctx['dataset_id']} contains 0 market events for {ctx['target_market_str']}:{ctx['target_symbol']}",
            "next_action": "Freeze a non-empty dataset window",
        }

    # Fail-closed model check shared identically with run_backtest!
    if ctx["model_block"] is not None:
        return {
            **ctx["model_block"],
            "candidate_id": ctx["resolved_cand"],
            "dataset_id": ctx["dataset_id"],
            "experiment_id": ctx["experiment_id"],
            "checks": {
                "model_availability_check": {"passed": False, "code": ctx["model_block"]["code"]},
            },
        }

    try:
        from importlib.metadata import version as pkg_version
        import nautilus_trader  # noqa: F401
        from bq_nautilus.instruments import UnknownInstrumentSpecError

        nautilus_ver = pkg_version("nautilus_trader")
    except ImportError as exc:
        return {
            "status": "BLOCKED",
            "code": "ENGINE_UNAVAILABLE",
            "reason": f"nautilus_trader is required for shared-engine strategy validation: {exc}",
            "next_action": "Run validation in the locked Python 3.13 Nautilus environment",
        }

    exploratory_val = str(ctx["dependency_policy"]).startswith("exploratory") or str(ctx["dependency_policy"]) == "allow_partial"
    try:
        specs_map, instruments_map, brackets, spec_prov = _resolve_instruments_and_brackets(
            ctx["visible_events"],
            target_market=ctx["target_market"],
            target_symbol=ctx["target_symbol"],
            clock_policy=ctx["clock_policy"],
            as_of_utc_ns=ctx["stream_meta"]["effective_cutoff_ns"],
            strict_instrument_specs=bool(ctx["adopted_fill"].get("strict_instrument_specs", False)),
            allow_mid_window_spec_change=exploratory_val,
        )
    except MidWindowSpecChangeError as exc:
        return {
            "status": "BLOCKED",
            "code": "FUTURE_OR_MID_WINDOW_SPEC_CHANGE",
            "reason": str(exc),
            "mid_window_spec_changes": exc.changes,
            "spec_timeline": exc.timeline,
            "next_action": "Split evaluation at the spec observed_at_ns boundary so earlier ticks use only rules known at opening_visible_ns",
        }
    except UnknownInstrumentSpecError as exc:
        return {
            "status": "BLOCKED",
            "code": "MISSING_INSTRUMENT_SPEC",
            "reason": str(exc),
            "next_action": "Include contemporaneous exchange_info/leverage_bracket reference events in frozen dataset",
        }

    visible_events = ctx["visible_events"]
    target_events = ctx["target_events"]
    clock_policy = ctx["clock_policy"]
    target_market = ctx["target_market"]
    target_symbol = ctx["target_symbol"]
    model_bundle_dir = (
        str(getattr(ctx["model_bundle"], "bundle_dir", None) or ctx["model_rec"].get("bundle_dir") or "") or None
    )

    ts_list = sorted(
        {
            vis
            for e in target_events
            if (vis := resolve_event_clock(e, clock_policy=clock_policy).visible_ns) is not None and vis > 0
        }
    )
    if ctx["model_available_at_ns"] > 0:
        post_ts = [t for t in ts_list if t >= ctx["model_available_at_ns"]]
        cutoff_t = post_ts[len(post_ts) // 2] if len(post_ts) >= 2 else (ts_list[len(ts_list) // 2] if ts_list else 0)
    else:
        cutoff_t = ts_list[len(ts_list) // 2] if ts_list else 0

    def _run_shared(
        ev_stream: Sequence[FeedEvent],
        *,
        cand_name: str | None = None,
        cutoff_override: int | None = None,
        extra_symbols: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        decl = list(ctx["declared_symbols"])
        if extra_symbols:
            decl.extend(extra_symbols)
        v_ev, t_ev, sm = _prepare_visible_event_stream(
            ev_stream,
            clock_policy=clock_policy,
            target_market=target_market,
            target_symbol=target_symbol,
            declared_symbols=decl,
            as_of_utc_ns=cutoff_override,
            feed_delay_ns=ctx["feed_delay_ns"],
            strict_clock=not ctx["dependency_policy"].startswith("exploratory"),
        )
        s_map, i_map, brk, _ = _resolve_instruments_and_brackets(
            v_ev,
            target_market=target_market,
            target_symbol=target_symbol,
            clock_policy=clock_policy,
            as_of_utc_ns=sm["effective_cutoff_ns"],
            strict_instrument_specs=bool(ctx["adopted_fill"].get("strict_instrument_specs", False)),
        )
        eff_cand = cand_name or ctx["resolved_cand"]
        return _execute_nautilus_once(
            visible_events=v_ev,
            target_events=t_ev,
            target_market=target_market,
            target_symbol=target_symbol,
            resolved_cand=eff_cand,
            params=ctx["params"],
            req_streams=ctx["req_streams"],
            clock_policy=clock_policy,
            dependency_policy=ctx["dependency_policy"],
            starting_usdt=ctx["starting_usdt"],
            starting_base=ctx["starting_base"],
            starting_position_qty=ctx["starting_position_qty"],
            starting_entry_price=ctx["starting_entry_price"],
            fee_m=ctx["maker_rate"],
            fee_t=ctx["taker_rate"],
            feed_delay_ns=ctx["feed_delay_ns"],
            submit_d=ctx["submit_ns"],
            modify_ns=ctx["modify_ns"],
            cancel_ns=ctx["cancel_ns"],
            report_d=ctx["report_ns"],
            adopted_fill=ctx["adopted_fill"],
            specs_map=s_map,
            instruments_map=i_map,
            brackets=brk,
            trader_suffix="VAL001",
            eval_start_utc_ns=ctx["eval_start_utc_ns"],
            effective_cutoff_ns=sm["effective_cutoff_ns"],
            model_bundle_dir=model_bundle_dir if eff_cand == "nautilus_causal_ml_v1" else None,
            model_available_at_ns=ctx["model_available_at_ns"] if eff_cand == "nautilus_causal_ml_v1" else 0,
        )

    # 1. Prefix-at-T perturbation test through the ACTUAL Nautilus candidate:
    # Compare physical prefix <= T vs full dataset + as_of=T vs prefix + extreme future tail > T!
    physical_prefix = [
        e
        for e in visible_events
        if (vis := resolve_event_clock(e, clock_policy=clock_policy).visible_ns) is not None and vis <= cutoff_t
    ]
    mutated_tail = [
        BookTickerEvent(
            venue="BINANCE",
            market=target_market,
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
    res_phys = _run_shared(physical_prefix, cutoff_override=cutoff_t)
    res_asof = _run_shared(visible_events, cutoff_override=cutoff_t)
    res_pert_full = _run_shared(list(physical_prefix) + mutated_tail, cutoff_override=None)

    tr_phys = _normalize_trace_for_causality(res_phys["telemetry"], cutoff_ns=cutoff_t)
    tr_asof = _normalize_trace_for_causality(res_asof["telemetry"], cutoff_ns=cutoff_t)
    tr_pert = _normalize_trace_for_causality(res_pert_full["telemetry"], cutoff_ns=cutoff_t)
    causality_ok = (tr_phys == tr_asof) and (tr_phys == tr_pert)

    # 2. Cross-symbol isolation check through the ACTUAL Nautilus candidate
    foreign_sym = "ETHUSDT" if target_symbol != "ETHUSDT" else "BTCUSDT"
    foreign_ev = BookTickerEvent(
        venue="BINANCE",
        market=target_market,
        symbol=foreign_sym,
        stream=Stream.BOOK_TICKER,
        update_id=888_888,
        best_bid_price=Decimal("2000"),
        best_bid_quantity=Decimal("500"),
        best_ask_price=Decimal("2001"),
        best_ask_quantity=Decimal("0.1"),
        receive_time_utc_ns=cutoff_t,
    )
    res_full_base = _run_shared(visible_events)
    res_full_foreign = _run_shared(list(visible_events) + [foreign_ev], extra_symbols=[foreign_sym])
    swap_isolated = _normalize_trace_for_causality(res_full_base["telemetry"]) == _normalize_trace_for_causality(
        res_full_foreign["telemetry"]
    )

    # 3. Late reference observation non-leakage check (explicitly NOT_APPLICABLE if candidate does not declare reference_data)
    declares_ref = "reference_data" in ctx["req_streams"]
    late_ref = ReferenceObservationEvent(
        venue="BINANCE",
        market=target_market,
        symbol=target_symbol,
        stream=Stream.REFERENCE_DATA,
        source_kind="open_interest_5m",
        payload_json=json.dumps({"openInterest": "999999"}),
        observe_time_utc_ns=cutoff_t + 180_000_000_000,
    )
    if declares_ref:
        res_with_late_ref = _run_shared(list(physical_prefix) + [late_ref], cutoff_override=None)
        late_ref_ok = _normalize_trace_for_causality(res_with_late_ref["telemetry"], cutoff_ns=cutoff_t) == tr_phys
        late_ref_check: dict[str, Any] = {
            "status": "PASS" if late_ref_ok else "FAIL",
            "passed": late_ref_ok,
            "applicable": True,
            "late_reference_observe_ns": str(cutoff_t + 180_000_000_000),
        }
    else:
        late_ref_ok = True
        late_ref_check = {
            "status": "NOT_APPLICABLE",
            "passed": True,
            "applicable": False,
            "reason": "Candidate does not declare reference_data dependency; verified leak detector via positive_control_leak_detector",
        }

    # 4. Positive control: intentional leaky probe MUST be caught by the prefix/late-reference comparator!
    probe_prefix = _positive_control_leaky_probe(
        physical_prefix, market=target_market, symbol=target_symbol, cutoff_ns=cutoff_t, clock_policy=clock_policy
    )
    probe_future_tail = _positive_control_leaky_probe(
        list(physical_prefix) + mutated_tail, market=target_market, symbol=target_symbol, cutoff_ns=cutoff_t, clock_policy=clock_policy
    )
    probe_late_ref = _positive_control_leaky_probe(
        list(physical_prefix) + [late_ref], market=target_market, symbol=target_symbol, cutoff_ns=cutoff_t, clock_policy=clock_policy
    )
    caught_future_tail = (probe_prefix != probe_future_tail) if probe_prefix else False
    caught_late_ref = (probe_prefix != probe_late_ref) if probe_prefix else False
    positive_control_ok = caught_future_tail and caught_late_ref

    # 5. Stream quality GAP gate check through the ACTUAL Nautilus candidate
    first_ts = ts_list[0] if ts_list else 1_000_000_000
    primary_stream = Stream(ctx["req_streams"][0]) if ctx["req_streams"] else Stream.BOOK_TICKER
    gap_ev = StreamHealthEvent(
        venue="BINANCE",
        market=target_market,
        symbol=target_symbol,
        stream=primary_stream,
        status="GAP",
        reason="validation_gap_probe",
        observed_time_utc_ns=max(1, first_ts - 10_000_000),
    )
    res_gap = _run_shared([gap_ev] + list(visible_events))
    gap_orders = len(res_gap["telemetry"]["orders"])
    gap_rejected = int(res_gap["telemetry"]["rejected_unhealthy"])
    # For ML candidate where all ticks might be pre-available, ensure 0 orders submitted during GAP
    gap_gate_ok = gap_orders == 0 and (
        gap_rejected > 0 or int(res_gap["telemetry"]["rejected_pre_available"]) > 0
    )

    # 6. Null negative control baseline sanity check through the ACTUAL Nautilus engine
    res_zero = _run_shared(visible_events, cand_name="neutral_zero_action_v1")
    null_control_ok = len(res_zero["telemetry"]["orders"]) == 0 and len(res_zero["telemetry"]["fills"]) == 0

    all_passed = causality_ok and swap_isolated and late_ref_ok and positive_control_ok and gap_gate_ok and null_control_ok
    checks = {
        "ast_audit": {"status": "PASS", "passed": True},
        "capability_check": {
            "status": "PASS",
            "passed": True,
            "required_streams": ctx["req_streams"],
            "available_streams": sorted(ctx["avail_streams"]),
        },
        "model_availability_check": {
            "status": "PASS" if ctx["model_id"] is not None else "NOT_APPLICABLE",
            "passed": True,
            "model_id": ctx["model_id"],
            "model_available_at_ns": str(ctx["model_available_at_ns"]) if ctx["model_available_at_ns"] else None,
        },
        "prefix_perturbation_at_t": {
            "status": "PASS" if causality_ok else "FAIL",
            "passed": causality_ok,
            "cutoff_utc_ns": str(cutoff_t),
            "physical_vs_asof_match": tr_phys == tr_asof,
            "physical_vs_perturbed_match": tr_phys == tr_pert,
            "prefix_decisions_count": len(tr_phys["decisions"]),
            "prefix_orders_count": len(tr_phys["orders"]),
        },
        "symbol_isolation_swap": {
            "status": "PASS" if swap_isolated else "FAIL",
            "passed": swap_isolated,
            "foreign_symbol": foreign_sym,
        },
        "late_reference_non_leakage": late_ref_check,
        "stream_quality_gap_gate": {
            "status": "PASS" if gap_gate_ok else "FAIL",
            "passed": gap_gate_ok,
            "stream_tested": primary_stream.value,
            "orders_during_gap": gap_orders,
            "rejected_unhealthy": gap_rejected,
        },
        "negative_control_zero_action": {
            "status": "PASS" if null_control_ok else "FAIL",
            "passed": null_control_ok,
            "orders_count": len(res_zero["telemetry"]["orders"]),
            "fills_count": len(res_zero["telemetry"]["fills"]),
        },
        "positive_control_leak_detector": {
            "status": "PASS" if positive_control_ok else "FAIL",
            "passed": positive_control_ok,
            "caught_future_tail_leak": caught_future_tail,
            "caught_late_reference_leak": caught_late_ref,
        },
    }

    val_identity = {
        "dataset_id": ctx["dataset_id"],
        "dataset_digest": ctx["ds_manifest"]["dataset_digest"],
        "experiment_id": ctx["experiment_id"],
        "candidate_id": ctx["resolved_cand"],
        "candidate_digest": ctx["exp"].get("candidate_digest", ctx["cand_spec"].code_version_digest),
        "model_id": ctx["model_id"],
        "model_digest": ctx["model_rec"].get("model_digest"),
        "engine_version": nautilus_ver,
        "checks": checks,
    }
    validation_id = f"val-{canonical_digest(val_identity)[:14]}"
    val_record = {
        "schema_version": "bq-strategy-validation.v2",
        "validation_id": validation_id,
        "status": "PASSED" if all_passed else "FAILED",
        "code": "VALIDATION_PASSED" if all_passed else "CAUSALITY_VIOLATION",
        "candidate_id": ctx["resolved_cand"],
        "candidate_digest": ctx["exp"].get("candidate_digest", ctx["cand_spec"].code_version_digest),
        "dataset_id": ctx["dataset_id"],
        "dataset_digest": ctx["ds_manifest"]["dataset_digest"],
        "experiment_id": ctx["experiment_id"],
        "model_id": ctx["model_id"],
        "model_digest": ctx["model_rec"].get("model_digest"),
        "engine": "nautilus",
        "engine_version": nautilus_ver,
        "split_index": split_index,
        "capability_profile": capability_profile or "strict_offline",
        "instrument_spec_provenance": spec_prov,
        "fill_profile_adopted": ctx["adopted_fill"],
        "checks": checks,
        "reason": "All static, capability, model, shared-engine causality, gap-gate, and positive-control checks passed"
        if all_passed
        else "One or more shared-engine validation gates failed",
        "next_action": "Proceed to run_backtest" if all_passed else "Fix strategy causality or instrument isolation before backtesting",
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    val_path = store.validations_dir / f"{validation_id}.json"
    atomic_write_json(val_path, val_record)
    val_record["validation_rel_path"] = store.rel_path(val_path)
    return val_record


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
    """Execute a Nautilus BacktestEngine run with strict cutoff, GAP gate, immutable attempt publishing, and Decimal MTM valuation."""
    # Pre-check candidate trust before registering a job
    exp_preview: dict[str, Any] = {}
    eff_exp_id = experiment_id
    if eff_exp_id is None:
        sel = store.get_active_selection()
        eff_exp_id = sel.get("active_experiment_id") or sel.get("experiment_id")
    if eff_exp_id is not None:
        exp_preview = get_experiment(store, eff_exp_id)
    resolved_cand_ref = candidate_id or exp_preview.get("candidate_id") or "neutral_bbo_imbalance_v1"
    cand_spec_preview = get_trusted_candidate(resolved_cand_ref)
    if cand_spec_preview is None:
        return {
            "status": "BLOCKED",
            "code": "UNTRUSTED_CANDIDATE",
            "reason": f"Candidate '{resolved_cand_ref}' is not registered in CANDIDATE_REGISTRY",
            "next_action": "Register or select a trusted candidate",
        }

    req_payload = {
        "dataset_id": dataset_id,
        "experiment_id": eff_exp_id,
        "candidate_id": cand_spec_preview.candidate_id,
        "model_id": model_id,
        "engine_lock": engine_lock,
        "clock_profile": clock_profile,
        "cost_profile": cost_profile,
        "fill_profile": fill_profile,
        "initial_state": initial_state,
        "seed": int(seed),
        "as_of_utc_ns": str(as_of_utc_ns) if as_of_utc_ns is not None else None,
        "allow_holdout": bool(allow_holdout),
        "sensitivity_sweep": bool(sensitivity_sweep),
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

    ctx, err = _resolve_execution_context(
        store,
        dataset_id=dataset_id,
        experiment_id=eff_exp_id,
        candidate_id=candidate_id,
        model_id=model_id,
        engine_lock=engine_lock,
        clock_profile=clock_profile,
        cost_profile=cost_profile,
        fill_profile=fill_profile,
        initial_state=initial_state,
        seed=seed,
        as_of_utc_ns=as_of_utc_ns,
    )
    if err is not None:
        store.update_job(
            job_id,
            status="failed",
            stage="validation",
            error_code=str(err.get("code", "VALIDATION_ERROR")),
            error_message=str(err.get("reason", "Validation blocked")),
        )
        return {**err, "job_id": job_id}
    assert ctx is not None

    ds_manifest = ctx["ds_manifest"]
    exp = ctx["exp"]
    cand_spec = ctx["cand_spec"]
    resolved_cand = ctx["resolved_cand"]
    visible_events = ctx["visible_events"]
    target_events = ctx["target_events"]
    stream_meta = ctx["stream_meta"]
    clock_policy = ctx["clock_policy"]
    dependency_policy = ctx["dependency_policy"]
    target_market = ctx["target_market"]
    target_market_str = ctx["target_market_str"]
    target_symbol = ctx["target_symbol"]

    # Comprehensive semantic input identity covering ALL semantic inputs (data, candidate, model,
    # initial_state, clock/cost/fill profiles, params, cutoff T, holdout, seed, sensitivity_sweep).
    normalized_initial_state = {
        "starting_usdt": str(ctx["starting_usdt"]),
        "starting_base": str(ctx["starting_base"]),
        "starting_position_qty": str(ctx["starting_position_qty"]),
        "starting_entry_price": str(ctx["starting_entry_price"]) if ctx["starting_entry_price"] is not None else None,
    }
    clock_profile_adopted = {
        "clock_policy": clock_policy,
        "feed_delay_ns": ctx["feed_delay_ns"],
        "submit_ns": ctx["submit_ns"],
        "modify_ns": ctx["modify_ns"],
        "cancel_ns": ctx["cancel_ns"],
        "report_ns": ctx["report_ns"],
    }
    cost_profile_adopted = {
        "profile_id": ctx["scenario"].get("profile_id", "scenario-20261130-v1"),
        "maker_bps": str(ctx["maker_bps"]),
        "taker_bps": str(ctx["taker_bps"]),
    }

    splits_cfg = exp.get("splits") or {}
    holdout_ns = splits_cfg.get("final_holdout_utc_ns")

    semantic_input_core = {
        "dataset_id": ctx["dataset_id"],
        "dataset_digest": ds_manifest["dataset_digest"],
        "events_file_sha256": ds_manifest.get("events_file_sha256"),
        "events_semantic_sha256": ds_manifest.get("events_semantic_sha256", ds_manifest.get("events_sha256")),
        "experiment_id": ctx["experiment_id"],
        "candidate_id": resolved_cand,
        "candidate_digest": exp.get("candidate_digest", cand_spec.code_version_digest),
        "params": ctx["params"],
        "model_id": ctx["model_id"],
        "model_digest": ctx["model_rec"].get("model_digest"),
        "model_available_at_ns": ctx["model_available_at_ns"],
        "engine_lock": engine_lock,
        "market": target_market_str,
        "symbol": target_symbol,
        "declared_symbols": ctx["declared_symbols"],
        "dependency_policy": dependency_policy,
        "initial_state": normalized_initial_state,
        "clock_profile_adopted": clock_profile_adopted,
        "cost_profile_adopted": cost_profile_adopted,
        "fill_profile_adopted": ctx["adopted_fill"],
        "as_of_utc_ns": str(as_of_utc_ns) if as_of_utc_ns is not None else None,
        "eval_start_utc_ns": str(ctx["eval_start_utc_ns"]) if ctx["eval_start_utc_ns"] is not None else None,
        "warmup_ns": str(ctx["ds_warmup_ns"]),
        "holdout_boundary_ns": str(holdout_ns) if holdout_ns is not None else None,
        "allow_holdout": bool(allow_holdout),
        "sensitivity_sweep": bool(sensitivity_sweep),
        "seed": int(seed),
    }
    semantic_input_digest = canonical_digest(semantic_input_core)
    attempt_id = uuid4().hex[:8]
    run_id = f"run-{semantic_input_digest[:12]}-{attempt_id}"
    trader_suffix = semantic_input_digest[:6].upper()
    staging_dir = store.runs_dir / f".staging_{run_id}_{uuid4().hex[:6]}"
    staging_dir.mkdir(parents=True, exist_ok=True)

    def _publish_staged_run(
        *,
        manifest: dict[str, Any],
        metrics: dict[str, Any],
        coverage_rows: list[dict[str, Any]],
        decisions: list[dict[str, Any]],
        orders: list[dict[str, Any]],
        fills: list[dict[str, Any]],
        ledger_rows: list[dict[str, Any]],
        status_str: str,
        rows_processed: int,
    ) -> dict[str, Any]:
        final_run_dir = store.runs_dir / run_id
        manifest["artifacts"] = {
            k: store.rel_path(final_run_dir / fname) for k, fname in ARTIFACT_KIND_MAP.items()
        }
        try:
            atomic_write_json(staging_dir / "manifest.json", manifest)
            atomic_write_json(staging_dir / "metrics.json", metrics)
            _parquet_write(
                staging_dir / "coverage.parquet",
                coverage_rows,
                pa.schema([("market", pa.string()), ("symbol", pa.string()), ("events_total", pa.int64())]),
            )
            _parquet_write(
                staging_dir / "decisions.parquet",
                decisions,
                pa.schema([("seq", pa.int64()), ("ts_ns", pa.string()), ("action", pa.string())]),
            )
            _parquet_write(
                staging_dir / "orders.parquet",
                orders,
                pa.schema([("client_order_id", pa.string()), ("ts_submit_ns", pa.string()), ("side", pa.string())]),
            )
            _parquet_write(
                staging_dir / "fills.parquet",
                fills,
                pa.schema(
                    [
                        ("trade_id", pa.string()),
                        ("ts_event_ns", pa.string()),
                        ("side", pa.string()),
                        ("qty", pa.string()),
                        ("px", pa.string()),
                    ]
                ),
            )
            _parquet_write(
                staging_dir / "ledger.parquet",
                ledger_rows,
                pa.schema([("ts_ns", pa.string()), ("client_order_id", pa.string()), ("visible_cash_usdt", pa.string())]),
            )
            published_dir = store.publish_attempt_dir(staging_dir, run_id)
        except Exception:
            shutil.rmtree(staging_dir, ignore_errors=True)
            raise

        store.register_run(
            run_id=run_id,
            experiment_id=ctx["experiment_id"],
            candidate_id=resolved_cand,
            dataset_id=ctx["dataset_id"],
            market=target_market_str,
            symbol=target_symbol,
            status=status_str,
            engine="nautilus",
            semantic_run_digest=manifest["semantic_run_digest"],
            manifest_rel_path=store.rel_path(published_dir / "manifest.json"),
        )
        store.update_job(
            job_id,
            status="succeeded",
            stage="completed",
            rows_in=len(ctx["raw_events"]),
            rows_processed=rows_processed,
            result_run_id=run_id,
            artifact_rel_path=store.rel_path(published_dir),
        )
        return {
            **manifest,
            "job_id": job_id,
            "metrics": metrics,
            "artifact_dir": store.rel_path(published_dir),
        }

    # Empty or degenerate coverage window -> explicit INSUFFICIENT_COVERAGE (distinguished from healthy 0-fill!)
    if not ctx["has_market_ticks"]:
        metrics = {
            "schema_version": "bq-backtest-metrics.v2",
            "run_id": run_id,
            "attempt_id": attempt_id,
            "status": "INSUFFICIENT_COVERAGE",
            "trades_count": 0,
            "fills_count": 0,
            "orders_count": 0,
            "decisions_count": 0,
            "ticks_seen": 0,
            "healthy_ticks_seen": 0,
            "coverage_ratio": 0.0,
            "starting_usdt": str(ctx["starting_usdt"]),
            "final_usdt": str(ctx["starting_usdt"]),
            "cash_balance_usdt": str(ctx["starting_usdt"]),
            "final_equity_usdt": str(ctx["starting_usdt"]),
            "net_equity_usdt": str(ctx["starting_usdt"]),
            "pnl_usdt": "0.00000000",
            "fees_paid_usdt": "0.00000000",
            "funding_pnl_usdt": "0.00000000",
            "total_return_pct": 0.0,
            "sensitivity_evaluation_status": "NOT_EVALUATED",
            "depends_on_uncalibrated_params": None,
            "reason": "Window contains zero market ticks for target symbol",
        }
        semantic_digest = canonical_digest(
            {"semantic_input_digest": semantic_input_digest, "status": "INSUFFICIENT_COVERAGE", "ticks_seen": 0}
        )
        manifest = {
            "schema_version": "bq-backtest-manifest.v2",
            "run_id": run_id,
            "attempt_id": attempt_id,
            "job_id": job_id,
            "engine": "nautilus",
            "status": "INSUFFICIENT_COVERAGE",
            "dataset_id": ctx["dataset_id"],
            "dataset_digest": ds_manifest["dataset_digest"],
            "experiment_id": ctx["experiment_id"],
            "candidate_id": resolved_cand,
            "candidate_digest": exp.get("candidate_digest", cand_spec.code_version_digest),
            "model_id": ctx["model_id"],
            "market": target_market_str,
            "symbol": target_symbol,
            "initial_state": normalized_initial_state,
            "clock_profile_adopted": clock_profile_adopted,
            "cost_profile_adopted": cost_profile_adopted,
            "fill_profile_adopted": ctx["adopted_fill"],
            "as_of_utc_ns": str(as_of_utc_ns) if as_of_utc_ns is not None else None,
            "semantic_input_digest": semantic_input_digest,
            "semantic_run_digest": semantic_digest,
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        return _publish_staged_run(
            manifest=manifest,
            metrics=metrics,
            coverage_rows=[{"market": target_market_str, "symbol": target_symbol, "events_total": 0}],
            decisions=[],
            orders=[],
            fills=[],
            ledger_rows=[],
            status_str="INSUFFICIENT_COVERAGE",
            rows_processed=0,
        )

    # Stream capability check strictly on visible stream!
    if ctx["missing_streams"]:
        shutil.rmtree(staging_dir, ignore_errors=True)
        store.update_job(
            job_id,
            status="failed",
            stage="capability_check",
            error_code="MISSING_REQUIRED_STREAM",
            error_message=f"Missing streams {ctx['missing_streams']}",
        )
        return {
            "status": "BLOCKED",
            "code": "MISSING_REQUIRED_STREAM",
            "job_id": job_id,
            "reason": f"Dataset {ctx['dataset_id']} lacks required streams {ctx['missing_streams']}; available={sorted(ctx['avail_streams'])}",
            "next_action": "Use dataset with required streams or pick a compatible strategy",
        }

    # Holdout seal check strictly on the exact same visible stream!
    if holdout_ns is not None and any(
        (vis := resolve_event_clock(e, clock_policy=clock_policy).visible_ns) is not None and vis >= int(holdout_ns)
        for e in visible_events
    ):
        if not allow_holdout:
            shutil.rmtree(staging_dir, ignore_errors=True)
            store.update_job(
                job_id,
                status="failed",
                stage="holdout_guard",
                error_code="HOLDOUT_LOCKED",
                error_message="Window touches sealed final holdout",
            )
            return {
                "status": "BLOCKED",
                "code": "HOLDOUT_LOCKED",
                "job_id": job_id,
                "reason": "Window intersects final_holdout_utc_ns; pass allow_holdout=True for audited final evaluation",
                "next_action": "Restrict end time before final_holdout_utc_ns or explicitly authorize allow_holdout=True",
            }
        store.record_holdout_access(ctx["experiment_id"] or "unspecified", actor=holdout_actor, action="run_backtest_holdout")

    # Model requirement / availability check shared identically with validate_strategy
    if ctx["model_block"] is not None:
        shutil.rmtree(staging_dir, ignore_errors=True)
        store.update_job(
            job_id,
            status="failed",
            stage="model_availability",
            error_code=ctx["model_block"]["code"],
            error_message=ctx["model_block"]["reason"],
        )
        return {**ctx["model_block"], "job_id": job_id}

    store.update_job(job_id, status="running", stage="executing_nautilus", rows_in=len(ctx["raw_events"]))

    from importlib.metadata import version as pkg_version
    from bq_nautilus.instruments import UnknownInstrumentSpecError

    nautilus_ver = pkg_version("nautilus_trader")

    exploratory_run = str(dependency_policy).startswith("exploratory") or str(dependency_policy) == "allow_partial"
    try:
        specs_map, instruments_map, brackets, spec_prov = _resolve_instruments_and_brackets(
            visible_events,
            target_market=target_market,
            target_symbol=target_symbol,
            clock_policy=clock_policy,
            as_of_utc_ns=stream_meta["effective_cutoff_ns"],
            strict_instrument_specs=bool(ctx["adopted_fill"].get("strict_instrument_specs", False)),
            allow_mid_window_spec_change=exploratory_run,
        )
    except MidWindowSpecChangeError as exc:
        shutil.rmtree(staging_dir, ignore_errors=True)
        store.update_job(
            job_id,
            status="failed",
            stage="instrument_spec_timeline",
            error_code="FUTURE_OR_MID_WINDOW_SPEC_CHANGE",
            error_message=str(exc),
        )
        return {
            "status": "BLOCKED",
            "code": "FUTURE_OR_MID_WINDOW_SPEC_CHANGE",
            "job_id": job_id,
            "reason": str(exc),
            "mid_window_spec_changes": exc.changes,
            "spec_timeline": exc.timeline,
            "next_action": "Truncate cutoff before the later spec observation or split into segmented runs at observed_at_ns",
        }
    except UnknownInstrumentSpecError as exc:
        shutil.rmtree(staging_dir, ignore_errors=True)
        store.update_job(
            job_id,
            status="failed",
            stage="instrument_spec",
            error_code="MISSING_INSTRUMENT_SPEC",
            error_message=str(exc),
        )
        return {
            "status": "BLOCKED",
            "code": "MISSING_INSTRUMENT_SPEC",
            "job_id": job_id,
            "reason": str(exc),
            "next_action": "Include frozen exchange_info/leverage_bracket reference events or disable strict_instrument_specs",
        }

    model_bundle_dir = (
        str(getattr(ctx["model_bundle"], "bundle_dir", None) or ctx["model_rec"].get("bundle_dir") or "") or None
    )

    try:
        res = _execute_nautilus_once(
            visible_events=visible_events,
            target_events=target_events,
            target_market=target_market,
            target_symbol=target_symbol,
            resolved_cand=resolved_cand,
            params=ctx["params"],
            req_streams=ctx["req_streams"],
            clock_policy=clock_policy,
            dependency_policy=dependency_policy,
            starting_usdt=ctx["starting_usdt"],
            starting_base=ctx["starting_base"],
            starting_position_qty=ctx["starting_position_qty"],
            starting_entry_price=ctx["starting_entry_price"],
            fee_m=ctx["maker_rate"],
            fee_t=ctx["taker_rate"],
            feed_delay_ns=ctx["feed_delay_ns"],
            submit_d=ctx["submit_ns"],
            modify_ns=ctx["modify_ns"],
            cancel_ns=ctx["cancel_ns"],
            report_d=ctx["report_ns"],
            adopted_fill=ctx["adopted_fill"],
            specs_map=specs_map,
            instruments_map=instruments_map,
            brackets=brackets,
            trader_suffix=trader_suffix,
            eval_start_utc_ns=ctx["eval_start_utc_ns"],
            effective_cutoff_ns=stream_meta["effective_cutoff_ns"],
            model_bundle_dir=model_bundle_dir,
            model_available_at_ns=ctx["model_available_at_ns"],
        )
    except Exception as exc:
        shutil.rmtree(staging_dir, ignore_errors=True)
        store.update_job(
            job_id,
            status="failed",
            stage="executing_nautilus",
            error_code="EXECUTION_ERROR",
            error_message=str(exc),
        )
        raise

    telem = res["telemetry"]
    val = res["valuation"]
    book_type_str = res["book_type"]
    ticks_seen = int(telem["ticks_seen"])
    healthy_ticks_seen = int(telem["healthy_ticks_seen"])
    exploratory_mode = dependency_policy.startswith("exploratory") or dependency_policy == "allow_partial"
    ds_partial = bool(ctx["ds_manifest"].get("partial_coverage") or int(ctx["ds_manifest"].get("missing_chunks") or 0) > 0)
    delivered_health_ratio = round(healthy_ticks_seen / ticks_seen, 6) if ticks_seen > 0 else 0.0
    coverage_ratio = delivered_health_ratio

    # In strict mode, a window with 0 healthy ticks (e.g. unrecovered GAP across the entire window)
    # cannot be reported as PASSED; mark explicit INSUFFICIENT_COVERAGE!
    if (not exploratory_mode) and ticks_seen > 0 and healthy_ticks_seen == 0 and int(telem["rejected_unhealthy"]) > 0:
        run_status = "INSUFFICIENT_COVERAGE"
    else:
        run_status = "PASSED"
    run_promotable = bool(run_status == "PASSED" and not ds_partial and clock_policy == "recorder_receive_utc_ns")

    # Sensitivity evaluation: explicitly NOT_EVALUATED when sensitivity_sweep=False!
    fees_cfg = ctx["scenario"].get("fees", {})
    if sensitivity_sweep:
        stress_add = Decimal(str(fees_cfg.get("stress_add_bps_per_side", 2))) / Decimal("10000")
        stressed = _execute_nautilus_once(
            visible_events=visible_events,
            target_events=target_events,
            target_market=target_market,
            target_symbol=target_symbol,
            resolved_cand=resolved_cand,
            params=ctx["params"],
            req_streams=ctx["req_streams"],
            clock_policy=clock_policy,
            dependency_policy=dependency_policy,
            starting_usdt=ctx["starting_usdt"],
            starting_base=ctx["starting_base"],
            starting_position_qty=ctx["starting_position_qty"],
            starting_entry_price=ctx["starting_entry_price"],
            fee_m=ctx["maker_rate"] + stress_add,
            fee_t=ctx["taker_rate"] + stress_add,
            feed_delay_ns=ctx["feed_delay_ns"],
            submit_d=100_000_000,
            modify_ns=ctx["modify_ns"],
            cancel_ns=ctx["cancel_ns"],
            report_d=ctx["report_ns"],
            adopted_fill=ctx["adopted_fill"],
            specs_map=specs_map,
            instruments_map=instruments_map,
            brackets=brackets,
            trader_suffix=trader_suffix,
            eval_start_utc_ns=ctx["eval_start_utc_ns"],
            effective_cutoff_ns=stream_meta["effective_cutoff_ns"],
            model_bundle_dir=model_bundle_dir,
            model_available_at_ns=ctx["model_available_at_ns"],
        )
        base_pnl = Decimal(val["pnl_usdt"]) if val["pnl_usdt"] is not None else Decimal(0)
        stress_pnl = (
            Decimal(stressed["valuation"]["pnl_usdt"])
            if stressed["valuation"]["pnl_usdt"] is not None
            else Decimal(0)
        )
        base_pos = base_pnl >= 0
        stress_pos = stress_pnl >= 0
        sign_flipped = (base_pos != stress_pos) if bool(telem["fills"]) else False
        depends_on_uncalibrated: bool | None = sign_flipped
        sensitivity_status = "EVALUATED"
        sensitivity_notes = [
            {
                "scenario": "fee_+2bps_submit_100ms",
                "pnl_usdt": stressed["valuation"]["pnl_usdt"],
                "sign_flipped": sign_flipped,
            }
        ]
    else:
        depends_on_uncalibrated = None
        sensitivity_status = "NOT_EVALUATED"
        sensitivity_notes = []

    fills = telem["fills"]
    decisions = telem["decisions"]
    orders = telem["orders"]
    ledger_rows = telem["ledger_events"]
    unhealthy_intervals = telem["unhealthy_intervals"]
    coverage_rows = [
        {
            "market": target_market_str,
            "symbol": target_symbol,
            "events_total": len(target_events),
            "warmup_ticks_seen": int(telem["warmup_ticks_seen"]),
            "ticks_seen": ticks_seen,
            "healthy_ticks_seen": healthy_ticks_seen,
            "exploratory_gap_ticks": int(telem["exploratory_gap_ticks"]),
            "coverage_ratio": coverage_ratio,
            "book_type": book_type_str,
            "rejected_pre_available": int(telem["rejected_pre_available"]),
            "rejected_unhealthy": int(telem["rejected_unhealthy"]),
            "unhealthy_intervals_count": len(unhealthy_intervals),
        }
    ]

    metrics = {
        "schema_version": "bq-backtest-metrics.v2",
        "run_id": run_id,
        "attempt_id": attempt_id,
        "status": run_status,
        "promotable": run_promotable,
        "coverage_status": "PARTIAL" if ds_partial else "COMPLETE",
        "partial_coverage": ds_partial,
        "requested_window_complete": not ds_partial,
        "delivered_health_ratio": delivered_health_ratio,
        "trades_count": len(fills),
        "fills_count": len(fills),
        "orders_count": len(orders),
        "decisions_count": len(decisions),
        "warmup_ticks_seen": int(telem["warmup_ticks_seen"]),
        "ticks_seen": ticks_seen,
        "healthy_ticks_seen": healthy_ticks_seen,
        "exploratory_gap_ticks": int(telem["exploratory_gap_ticks"]),
        "coverage_ratio": coverage_ratio,
        "rejected_pre_available": int(telem["rejected_pre_available"]),
        "rejected_unhealthy": int(telem["rejected_unhealthy"]),
        "unhealthy_intervals": unhealthy_intervals,
        "pending_reports_after_cutoff_count": len(telem["pending_reports_after_cutoff"]),
        **val,
        "sensitivity_evaluation_status": sensitivity_status,
        "depends_on_uncalibrated_params": depends_on_uncalibrated,
        "sensitivity_checks": sensitivity_notes,
        "evidence_labels": {
            "light_bbo_delay": ctx["scenario"].get("visible_time", {}).get("light_two_bbo_delay_ms", {}).get("status", "proxy"),
            "order_latency": ctx["scenario"].get("order_latency", {}).get("status", "assumed"),
            "fees": ctx["scenario"].get("fees", {}).get("status", "assumed"),
            "queue_and_impact": ctx["scenario"].get("queue_and_impact", {}).get("status", "assumed"),
            "instrument_spec": "measured" if spec_prov["target_spec_status"] == "measured_frozen_spec" else "assumed",
            "valuation_price": "measured" if val["official_mark_available"] else "proxy",
        },
    }

    normalized_fills_for_digest = [
        {
            "market": f["market"],
            "symbol": f["symbol"],
            "side": f["side"],
            "qty": f["qty"],
            "px": f["px"],
            "fee_usdt": f["fee_usdt"],
            "liquidity_side": f["liquidity_side"],
            "ts_event_ns": f["ts_event_ns"],
            "ts_init_ns": f["ts_init_ns"],
        }
        for f in fills
    ]
    semantic_core = {
        "semantic_input_digest": semantic_input_digest,
        "engine_version": nautilus_ver,
        "instrument_spec_digest": spec_prov["spec_digest"],
        "book_type": book_type_str,
        "status": run_status,
        "metrics": {
            "trades_count": len(fills),
            "orders_count": len(orders),
            "decisions_count": len(decisions),
            "ticks_seen": ticks_seen,
            "healthy_ticks_seen": healthy_ticks_seen,
            "rejected_unhealthy": int(telem["rejected_unhealthy"]),
            "starting_equity_usdt": val["starting_equity_usdt"],
            "cash_balance_usdt": val["cash_balance_usdt"],
            "inventory_qty": val["inventory_qty"],
            "realized_pnl_usdt": val["realized_pnl_usdt"],
            "unrealized_pnl_usdt": val["unrealized_pnl_usdt"],
            "fees_paid_usdt": val["fees_paid_usdt"],
            "funding_pnl_usdt": val["funding_pnl_usdt"],
            "net_equity_usdt": val["net_equity_usdt"],
            "pnl_usdt": val["pnl_usdt"],
        },
        "fills": normalized_fills_for_digest,
    }
    semantic_run_digest = canonical_digest(semantic_core)

    manifest = {
        "schema_version": "bq-backtest-manifest.v2",
        "run_id": run_id,
        "attempt_id": attempt_id,
        "job_id": job_id,
        "engine": "nautilus",
        "engine_version": nautilus_ver,
        "status": run_status,
        "dataset_id": ctx["dataset_id"],
        "dataset_digest": ds_manifest["dataset_digest"],
        "dataset_integrity": ds_manifest.get("integrity_verification"),
        "experiment_id": ctx["experiment_id"],
        "candidate_id": resolved_cand,
        "candidate_digest": exp.get("candidate_digest", cand_spec.code_version_digest),
        "model_id": ctx["model_id"],
        "model_digest": ctx["model_rec"].get("model_digest"),
        "model_available_at_ns": str(ctx["model_available_at_ns"]) if ctx["model_available_at_ns"] else None,
        "market": target_market_str,
        "symbol": target_symbol,
        "declared_symbols": ctx["declared_symbols"],
        "book_type": book_type_str,
        "liquidity_consumption": True,
        "bar_execution": False,
        "clock_policy": clock_policy,
        "dependency_policy": dependency_policy,
        "as_of_utc_ns": str(as_of_utc_ns) if as_of_utc_ns is not None else None,
        "effective_cutoff_ns": str(stream_meta["effective_cutoff_ns"]) if stream_meta["effective_cutoff_ns"] is not None else None,
        "eval_start_utc_ns": str(ctx["eval_start_utc_ns"]) if ctx["eval_start_utc_ns"] is not None else None,
        "initial_state": normalized_initial_state,
        "cost_profile_id": ctx["scenario"].get("profile_id", "scenario-20261130-v1"),
        "cost_profile_adopted": cost_profile_adopted,
        "clock_profile_adopted": clock_profile_adopted,
        "fill_profile_adopted": ctx["adopted_fill"],
        "instrument_spec_provenance": spec_prov,
        "valuation_methodology": {
            "start_source": val["start_valuation_source"],
            "end_source": val["valuation_price_source"],
            "official_mark_available": val["official_mark_available"],
            "valuation_gap": val["valuation_gap"],
        },
        "seed": int(seed),
        "semantic_input_digest": semantic_input_digest,
        "semantic_run_digest": semantic_run_digest,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
    }

    return _publish_staged_run(
        manifest=manifest,
        metrics=metrics,
        coverage_rows=coverage_rows,
        decisions=decisions,
        orders=orders,
        fills=fills,
        ledger_rows=ledger_rows,
        status_str=run_status,
        rows_processed=len(target_events),
    )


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
        out = {**manifest, "metrics": metrics}
        # Clearly tag pre-fix v1 runs that lacked attempt_id / start-end MTM valuation
        if manifest.get("schema_version") == "bq-backtest-manifest.v1" and "attempt_id" not in manifest:
            out["legacy_provenance_warning"] = "旧版本，输入或估值待复算"
        return out
    # Legacy bq_mcp summary.json fallback compatibility
    legacy_p = run_dir / "summary.json"
    if legacy_p.is_file():
        summary = json.loads(legacy_p.read_text(encoding="utf-8"))
        return {
            "schema_version": "bq-backtest-manifest.legacy",
            "run_id": run_id,
            "engine": "legacy",
            "status": summary.get("status", "LEGACY"),
            "legacy_provenance_warning": "旧版本，输入或估值待复算",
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
    diff_keys = (
        "dataset_digest",
        "market",
        "symbol",
        "engine",
        "book_type",
        "cost_profile_id",
        "cost_profile_adopted",
        "clock_profile_adopted",
        "fill_profile_adopted",
        "initial_state",
        "as_of_utc_ns",
        "model_id",
        "seed",
    )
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
            fill_div = sum(
                1
                for a, b in zip(bf, of)
                if (a.get("ts_event_ns"), a.get("px"), a.get("qty")) != (b.get("ts_event_ns"), b.get("px"), b.get("qty"))
            ) + abs(len(bf) - len(of))

        def _dec_or_zero(d: dict[str, Any], key: str) -> Decimal:
            v = d.get(key)
            return Decimal(str(v)) if v is not None else Decimal(0)

        comparisons.append(
            {
                "base_run_id": base["run_id"],
                "other_run_id": other["run_id"],
                "strictly_comparable": comparable,
                "config_differences": changed,
                "levels": {
                    "input_diff": {"same_dataset": base.get("dataset_digest") == other.get("dataset_digest"), "diffs": changed},
                    "decision_diff": {
                        "diverged_decisions": dec_div,
                        "delta_decisions": int(om.get("decisions_count", 0)) - int(bm.get("decisions_count", 0)),
                    },
                    "fill_diff": {
                        "diverged_fills": fill_div,
                        "delta_fills": int(om.get("trades_count", 0)) - int(bm.get("trades_count", 0)),
                    },
                    "cash_diff": {
                        "delta_fees_paid_usdt": str(_dec_or_zero(om, "fees_paid_usdt") - _dec_or_zero(bm, "fees_paid_usdt")),
                        "delta_pnl_usdt": str(_dec_or_zero(om, "pnl_usdt") - _dec_or_zero(bm, "pnl_usdt")),
                        "delta_final_usdt": str(_dec_or_zero(om, "final_usdt") - _dec_or_zero(bm, "final_usdt")),
                    },
                },
                "delta": {
                    "trades_count": int(om.get("trades_count", 0)) - int(bm.get("trades_count", 0)),
                    "decisions_count": int(om.get("decisions_count", 0)) - int(bm.get("decisions_count", 0)),
                    "fees_paid_usdt": str(_dec_or_zero(om, "fees_paid_usdt") - _dec_or_zero(bm, "fees_paid_usdt")),
                    "pnl_usdt": str(_dec_or_zero(om, "pnl_usdt") - _dec_or_zero(bm, "pnl_usdt")),
                    "total_return_pct": float(om.get("total_return_pct") or 0.0) - float(bm.get("total_return_pct") or 0.0),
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
            if cand.is_file():
                target = cand
            elif (store.validations_dir / f"{artifact_id}.json").is_file():
                target = (store.validations_dir / f"{artifact_id}.json").resolve()
            else:
                target = (store.workspace_root / artifact_id).resolve()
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
