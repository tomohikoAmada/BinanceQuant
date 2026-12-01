"""Independent Decimal start/end mark-to-market accounting & equity valuation for M-NT4.5."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Sequence

from bq_feed.events import (
    AggTradeEvent,
    BookTickerEvent,
    FeedEvent,
    Market,
    MarkPriceEvent,
    ReferenceObservationEvent,
)

from .clocks import resolve_event_clock

ZERO = Decimal("0")
Q8 = Decimal("0.00000001")


def _fmt_dec(val: Decimal | None) -> str | None:
    if val is None:
        return None
    return f"{val.quantize(Q8):f}"


@dataclass(frozen=True, slots=True)
class ValuationAnchor:
    price: Decimal | None
    source: str
    official_mark: bool
    ts_ns: int | None


def _resolve_valuation_anchors(
    events: Sequence[FeedEvent],
    *,
    market: Market,
    symbol: str,
    clock_policy: str,
) -> tuple[ValuationAnchor, ValuationAnchor, list[tuple[int, Decimal]]]:
    """Extract start & end visible valuation prices strictly from the visible window.

    - Spot: prefers first/last visible BBO mid, falling back to first/last visible trade price.
    - USD-M Perpetual: prioritizes observed MarkPriceEvent; if absent, explicitly records a
      valuation gap and exposes BBO mid (or last trade) as an explicit quote proxy.
    """
    bbo_mids: list[tuple[int, Decimal]] = []
    trades: list[tuple[int, Decimal]] = []
    marks: list[tuple[int, Decimal]] = []

    for ev in events:
        if ev.market != market or ev.symbol != symbol:
            continue
        vis = resolve_event_clock(ev, clock_policy=clock_policy).visible_ns
        if vis is None:
            continue
        if isinstance(ev, MarkPriceEvent):
            marks.append((vis, Decimal(ev.mark_price)))
        elif isinstance(ev, BookTickerEvent):
            mid = (Decimal(ev.best_bid_price) + Decimal(ev.best_ask_price)) / Decimal(2)
            bbo_mids.append((vis, mid))
        elif isinstance(ev, AggTradeEvent):
            trades.append((vis, Decimal(ev.price)))

    if market == Market.USDM:
        if marks:
            start_a = ValuationAnchor(marks[0][1], "observed_mark_price", True, marks[0][0])
            end_a = ValuationAnchor(marks[-1][1], "observed_mark_price", True, marks[-1][0])
            return start_a, end_a, marks
        if bbo_mids:
            start_a = ValuationAnchor(bbo_mids[0][1], "bbo_mid_proxy_no_official_mark", False, bbo_mids[0][0])
            end_a = ValuationAnchor(bbo_mids[-1][1], "bbo_mid_proxy_no_official_mark", False, bbo_mids[-1][0])
            return start_a, end_a, bbo_mids
        if trades:
            start_a = ValuationAnchor(trades[0][1], "trade_price_proxy_no_official_mark", False, trades[0][0])
            end_a = ValuationAnchor(trades[-1][1], "trade_price_proxy_no_official_mark", False, trades[-1][0])
            return start_a, end_a, trades
        empty = ValuationAnchor(None, "unavailable", False, None)
        return empty, empty, []

    # Spot
    if bbo_mids:
        start_a = ValuationAnchor(bbo_mids[0][1], "first_visible_bbo_mid", True, bbo_mids[0][0])
        end_a = ValuationAnchor(bbo_mids[-1][1], "last_visible_bbo_mid", True, bbo_mids[-1][0])
        return start_a, end_a, bbo_mids
    if trades:
        start_a = ValuationAnchor(trades[0][1], "first_visible_trade_price", True, trades[0][0])
        end_a = ValuationAnchor(trades[-1][1], "last_visible_trade_price", True, trades[-1][0])
        return start_a, end_a, trades
    empty = ValuationAnchor(None, "unavailable", False, None)
    return empty, empty, []


def _price_at_or_before(series: Sequence[tuple[int, Decimal]], ts_ns: int) -> Decimal | None:
    best: Decimal | None = None
    for t, px in series:
        if t <= ts_ns:
            best = px
        else:
            break
    return best


def compute_independent_valuation(
    *,
    market: Market,
    symbol: str,
    visible_events: Sequence[FeedEvent],
    fills: Sequence[dict[str, Any]],
    starting_usdt: Decimal,
    starting_base: Decimal,
    engine_final_usdt: Decimal | None = None,
    engine_final_base: Decimal | None = None,
    clock_policy: str = "recorder_receive_utc_ns",
    starting_position_qty: Decimal = ZERO,
    starting_entry_price: Decimal | None = None,
) -> dict[str, Any]:
    """Compute exact Decimal start/end NAV, cash, inventory, realized/unrealized PnL, fees, funding, and benchmark."""
    start_anchor, end_anchor, price_series = _resolve_valuation_anchors(
        visible_events,
        market=market,
        symbol=symbol,
        clock_policy=clock_policy,
    )

    fees_paid = sum((Decimal(str(f["fee_usdt"])) for f in fills), ZERO)
    realized_pnl = ZERO
    funding_pnl = ZERO

    # Collect settled funding events for USD-M within the visible window (once per unique funding_time_ms)
    funding_events: list[tuple[int, int, Decimal]] = []
    if market == Market.USDM:
        seen_ft: set[int] = set()
        for ev in visible_events:
            if (
                isinstance(ev, ReferenceObservationEvent)
                and ev.market == market
                and ev.symbol == symbol
                and ev.funding_rate_settled is not None
                and ev.funding_time_ms is not None
            ):
                ft_ms = int(ev.funding_time_ms)
                if ft_ms in seen_ft:
                    continue
                vis = resolve_event_clock(ev, clock_policy=clock_policy).visible_ns
                if vis is None:
                    continue
                seen_ft.add(ft_ms)
                funding_events.append((vis, ft_ms, Decimal(ev.funding_rate_settled)))
        funding_events.sort(key=lambda x: x[0])

    # Sort fills chronologically by execution timestamp
    ordered_fills = sorted(fills, key=lambda f: int(f["ts_event_ns"]))

    if market == Market.SPOT:
        cash = starting_usdt
        inv = starting_base
        avg_cost = start_anchor.price if (inv > ZERO and start_anchor.price is not None) else ZERO
        starting_equity: Decimal | None = (
            starting_usdt + (starting_base * start_anchor.price if starting_base != ZERO else ZERO)
            if (starting_base == ZERO or start_anchor.price is not None)
            else None
        )

        for f in ordered_fills:
            qty = Decimal(str(f["qty"]))
            px = Decimal(str(f["px"]))
            fee = Decimal(str(f["fee_usdt"]))
            if f["side"] == "BUY":
                cash -= qty * px + fee
                new_inv = inv + qty
                if new_inv > ZERO:
                    avg_cost = ((inv * avg_cost) + (qty * px)) / new_inv
                inv = new_inv
            else:
                cash += qty * px - fee
                sold = min(qty, inv) if inv > ZERO else ZERO
                if sold > ZERO:
                    realized_pnl += sold * (px - avg_cost)
                inv -= qty
                if inv <= ZERO:
                    avg_cost = ZERO

        if inv == ZERO:
            unrealized_pnl: Decimal | None = ZERO
            net_equity: Decimal | None = cash
            valuation_status = "OK_FLAT"
            valuation_gap = False
            valuation_gap_reason = None
        elif end_anchor.price is not None:
            unrealized_pnl = inv * (end_anchor.price - avg_cost)
            net_equity = cash + inv * end_anchor.price
            valuation_status = "OK"
            valuation_gap = False
            valuation_gap_reason = None
        else:
            unrealized_pnl = None
            net_equity = None
            valuation_status = "UNAVAILABLE_VALUATION_PRICE"
            valuation_gap = True
            valuation_gap_reason = "no_visible_spot_valuation_price_for_open_inventory"

        pnl_usdt = (net_equity - starting_equity) if (net_equity is not None and starting_equity is not None) else None
        ret_pct = (
            float((pnl_usdt / starting_equity) * Decimal(100))
            if (pnl_usdt is not None and starting_equity is not None and starting_equity > ZERO)
            else None
        )
        bench_ret_pct = (
            float(((end_anchor.price - start_anchor.price) / start_anchor.price) * Decimal(100))
            if (start_anchor.price is not None and end_anchor.price is not None and start_anchor.price > ZERO)
            else None
        )
        engine_cash_diff = (engine_final_usdt - cash) if engine_final_usdt is not None else ZERO
        engine_base_diff = (engine_final_base - inv) if engine_final_base is not None else ZERO

        return {
            "valuation_status": valuation_status,
            "starting_usdt": str(starting_usdt),
            "starting_inventory_qty": str(starting_base),
            "starting_equity_usdt": _fmt_dec(starting_equity),
            "final_usdt": _fmt_dec(cash),
            "cash_balance_usdt": _fmt_dec(cash),
            "inventory_qty": str(inv),
            "avg_entry_price": _fmt_dec(avg_cost) if inv != ZERO else None,
            "realized_pnl_usdt": _fmt_dec(realized_pnl),
            "unrealized_pnl_usdt": _fmt_dec(unrealized_pnl),
            "fees_paid_usdt": _fmt_dec(fees_paid),
            "funding_pnl_usdt": _fmt_dec(ZERO),
            "net_equity_usdt": _fmt_dec(net_equity),
            "pnl_usdt": _fmt_dec(pnl_usdt),
            "total_return_pct": ret_pct,
            "benchmark_return_pct": bench_ret_pct,
            "start_valuation_price": str(start_anchor.price) if start_anchor.price is not None else None,
            "end_valuation_price": str(end_anchor.price) if end_anchor.price is not None else None,
            "start_valuation_source": start_anchor.source,
            "valuation_price_source": end_anchor.source,
            "official_mark_available": True,
            "valuation_gap": valuation_gap,
            "valuation_gap_reason": valuation_gap_reason,
            "engine_cash_reconciliation_diff_usdt": _fmt_dec(engine_cash_diff),
            "engine_inventory_reconciliation_diff": str(engine_base_diff),
        }

    # USD-M Linear Perpetual
    pos_qty = starting_position_qty
    avg_entry = (
        starting_entry_price
        if starting_entry_price is not None
        else (start_anchor.price if (pos_qty != ZERO and start_anchor.price is not None) else ZERO)
    )
    start_upnl = (
        pos_qty * (start_anchor.price - avg_entry)
        if (pos_qty != ZERO and start_anchor.price is not None)
        else (ZERO if pos_qty == ZERO else None)
    )
    starting_equity = (starting_usdt + start_upnl) if start_upnl is not None else None

    # Merge fills and settled funding in causal chronological order
    timeline: list[tuple[int, int, str, Any]] = []
    for idx, f in enumerate(ordered_fills):
        timeline.append((int(f["ts_event_ns"]), idx, "fill", f))
    for idx, fe in enumerate(funding_events):
        timeline.append((fe[0], len(ordered_fills) + idx, "funding", fe))
    timeline.sort(key=lambda item: (item[0], item[1]))

    for ts_ns, _ord, kind, item in timeline:
        if kind == "funding":
            _vis, ft_ms, rate = item
            if pos_qty != ZERO:
                mark_px = _price_at_or_before(price_series, ft_ms * 1_000_000) or _price_at_or_before(price_series, ts_ns)
                if mark_px is not None:
                    # Positive funding rate: longs pay, shorts receive
                    funding_pnl += -(pos_qty * mark_px * rate)
            continue

        f = item
        qty = Decimal(str(f["qty"]))
        px = Decimal(str(f["px"]))
        dq = qty if f["side"] == "BUY" else -qty

        if pos_qty == ZERO or (pos_qty > ZERO and dq > ZERO) or (pos_qty < ZERO and dq < ZERO):
            new_qty = pos_qty + dq
            if new_qty != ZERO:
                avg_entry = ((abs(pos_qty) * avg_entry) + (abs(dq) * px)) / abs(new_qty)
            pos_qty = new_qty
        else:
            close_qty = min(abs(pos_qty), abs(dq))
            if pos_qty > ZERO:
                realized_pnl += close_qty * (px - avg_entry)
            else:
                realized_pnl += close_qty * (avg_entry - px)
            new_qty = pos_qty + dq
            if new_qty == ZERO:
                avg_entry = ZERO
            elif (new_qty > ZERO) != (pos_qty > ZERO):
                avg_entry = px
            pos_qty = new_qty

    cash = starting_usdt + realized_pnl - fees_paid + funding_pnl
    official_mark_avail = end_anchor.official_mark

    if pos_qty == ZERO:
        unrealized_pnl = ZERO
        net_equity = cash
        valuation_status = "OK_FLAT"
        valuation_gap = not official_mark_avail
        valuation_gap_reason = None if official_mark_avail else "no_observed_mark_price_position_flat_at_end"
    elif end_anchor.price is not None:
        unrealized_pnl = pos_qty * (end_anchor.price - avg_entry)
        net_equity = cash + unrealized_pnl
        if official_mark_avail:
            valuation_status = "OK_OFFICIAL_MARK"
            valuation_gap = False
            valuation_gap_reason = None
        else:
            valuation_status = "OK_PROXY_MARK_GAP"
            valuation_gap = True
            valuation_gap_reason = f"no_observed_mark_price_used_{end_anchor.source}"
    else:
        unrealized_pnl = None
        net_equity = None
        valuation_status = "UNAVAILABLE_VALUATION_PRICE"
        valuation_gap = True
        valuation_gap_reason = "no_observed_mark_or_quote_price_for_open_perpetual_position"

    pnl_usdt = (net_equity - starting_equity) if (net_equity is not None and starting_equity is not None) else None
    ret_pct = (
        float((pnl_usdt / starting_equity) * Decimal(100))
        if (pnl_usdt is not None and starting_equity is not None and starting_equity > ZERO)
        else None
    )
    bench_ret_pct = (
        float(((end_anchor.price - start_anchor.price) / start_anchor.price) * Decimal(100))
        if (start_anchor.price is not None and end_anchor.price is not None and start_anchor.price > ZERO)
        else None
    )
    # Note: engine_final_usdt from Nautilus margin account excludes external settled funding_events not fed to venue
    expected_engine_cash = starting_usdt + realized_pnl - fees_paid
    engine_cash_diff = (engine_final_usdt - expected_engine_cash) if engine_final_usdt is not None else ZERO

    return {
        "valuation_status": valuation_status,
        "starting_usdt": str(starting_usdt),
        "starting_inventory_qty": str(starting_position_qty),
        "starting_equity_usdt": _fmt_dec(starting_equity),
        "final_usdt": _fmt_dec(cash),
        "cash_balance_usdt": _fmt_dec(cash),
        "inventory_qty": str(pos_qty),
        "avg_entry_price": _fmt_dec(avg_entry) if pos_qty != ZERO else None,
        "realized_pnl_usdt": _fmt_dec(realized_pnl),
        "unrealized_pnl_usdt": _fmt_dec(unrealized_pnl),
        "fees_paid_usdt": _fmt_dec(fees_paid),
        "funding_pnl_usdt": _fmt_dec(funding_pnl),
        "net_equity_usdt": _fmt_dec(net_equity),
        "pnl_usdt": _fmt_dec(pnl_usdt),
        "total_return_pct": ret_pct,
        "benchmark_return_pct": bench_ret_pct,
        "start_valuation_price": str(start_anchor.price) if start_anchor.price is not None else None,
        "end_valuation_price": str(end_anchor.price) if end_anchor.price is not None else None,
        "start_valuation_source": start_anchor.source,
        "valuation_price_source": end_anchor.source,
        "official_mark_available": official_mark_avail,
        "valuation_gap": valuation_gap,
        "valuation_gap_reason": valuation_gap_reason,
        "engine_cash_reconciliation_diff_usdt": _fmt_dec(engine_cash_diff),
    }


__all__ = [
    "ValuationAnchor",
    "compute_independent_valuation",
]
