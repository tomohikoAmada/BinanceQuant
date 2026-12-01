"""Pure causal stateful microstructure feature engine: update(state, event)."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from decimal import Decimal
import math

from bq_feed.events import (
    AggTradeEvent,
    BookTickerEvent,
    DepthUpdateEvent,
    LiquidationEvent,
    Market,
    MarketEvent,
    MarkPriceEvent,
    OrderBookSnapshotEvent,
    ReferenceObservationEvent,
    Stream,
    StreamHealthEvent,
)


def _event_ts_ns(
    ev: MarketEvent,
    *,
    strict_receive_time: bool = False,
    allow_proxy_epoch_zero: bool = False,
) -> int | None:
    if isinstance(ev, ReferenceObservationEvent):
        recv = ev.receive_time_utc_ns if (ev.receive_time_utc_ns is not None and ev.receive_time_utc_ns > 0) else None
        obs = ev.observe_time_utc_ns if (ev.observe_time_utc_ns is not None and ev.observe_time_utc_ns > 0) else None
        if recv is not None and obs is not None:
            return max(int(recv), int(obs))
        if recv is not None:
            return int(recv)
        if obs is not None:
            return int(obs)
        if strict_receive_time:
            return None
        if ev.source_time_ms is not None and ev.source_time_ms > 0:
            return int(ev.source_time_ms) * 1_000_000
        return 0 if allow_proxy_epoch_zero else None
    if ev.receive_time_utc_ns is not None and ev.receive_time_utc_ns > 0:
        return int(ev.receive_time_utc_ns)
    if strict_receive_time:
        return None
    exch = (
        getattr(ev, "exchange_event_time_ms", None)
        or getattr(ev, "trade_time_ms", None)
        or getattr(ev, "order_trade_time_ms", None)
        or getattr(ev, "source_time_ms", None)
    )
    if exch is not None:
        return int(exch) * 1_000_000
    if allow_proxy_epoch_zero:
        return 0
    return None


def _is_bad_quality_flags(flags: tuple[str, ...] | list[str]) -> bool:
    for flag in flags:
        low = str(flag).lower()
        if low in {
            "sequence_gap",
            "ingress_drop",
            "reconnect_gap",
            "malformed",
            "queue_overflow",
            "ws_disconnect",
            "subscribe_failed",
            "out_of_order",
            "clock_jump",
            "depth_snapshot_superseded",
            "gap",
            "stale",
        } or any(tok in low for tok in ("drop", "gap", "malformed", "overflow")):
            return True
    return False


@dataclass(slots=True)
class FeatureVector:
    delivery_seq: int
    timestamp_ns: int
    market: str
    symbol: str
    health_valid: bool
    mid_price: float
    spread_bps: float
    microprice: float
    bbo_imbalance: float
    ofi: float
    net_limit_flow: float
    pcvr: float
    sweep_cluster: float
    fragmentation: float
    fsi: float
    j_engine: float
    volume_clock_bars: int
    kline_1s_close: float
    kline_5s_close: float


@dataclass(slots=True)
class _KlineBar:
    bucket_ns: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    trades: int


@dataclass(slots=True)
class SymbolFeatureState:
    symbol: str
    health_valid: bool = True
    health_reason: str = "OK"
    best_bid_price: Decimal | None = None
    best_bid_qty: Decimal | None = None
    best_ask_price: Decimal | None = None
    best_ask_qty: Decimal | None = None
    prev_bid_price: float | None = None
    prev_bid_qty: float | None = None
    prev_ask_price: float | None = None
    prev_ask_qty: float | None = None
    last_ofi: float = 0.0
    rolling_ofi: deque[float] = field(default_factory=lambda: deque(maxlen=20))
    depth_bids: dict[Decimal, Decimal] = field(default_factory=dict)
    depth_asks: dict[Decimal, Decimal] = field(default_factory=dict)
    # R1 NetLimitFlow / PCVR
    resting_adds: deque[float] = field(default_factory=lambda: deque(maxlen=50))
    resting_cancels: deque[float] = field(default_factory=lambda: deque(maxlen=50))
    traded_vols: deque[float] = field(default_factory=lambda: deque(maxlen=50))
    # R7/N5 Sweep cluster & fragmentation
    last_trade_ts_ns: int = 0
    last_trade_is_buy: bool | None = None
    sweep_run: int = 0
    trade_sizes: deque[float] = field(default_factory=lambda: deque(maxlen=32))
    # R9 FSI: basis + funding + throttled forceOrder count proxy
    funding_rate: float = 0.0
    predicted_funding_rate: float | None = None
    settled_funding_rate: float | None = None
    next_funding_time_ms: int | None = None
    mark_price_val: float | None = None
    index_price_val: float | None = None
    basis_bps: float = 0.0
    liq_events_window: deque[int] = field(default_factory=lambda: deque(maxlen=64))
    # Per-stream health & epoch tracking (R1/R4)
    stream_health: dict[Stream, bool] = field(default_factory=dict)
    stream_reasons: dict[Stream, str] = field(default_factory=dict)
    health_epoch: int = 0
    depth_synced: bool = False
    last_book_update_id: int | None = None
    had_book_before: bool = False
    last_reference_first_seen_ns: int | None = None
    reference_revision: int = 0
    # R6 J_engine: log returns for bipower jump test
    prev_mid_for_return: float | None = None
    log_returns: deque[float] = field(default_factory=lambda: deque(maxlen=60))
    # Dual clocks: physical 1s / 5s & volume clock
    kline_1s: _KlineBar | None = None
    kline_5s: _KlineBar | None = None
    volume_acc: float = 0.0
    volume_clock_bars: int = 0


@dataclass(slots=True)
class FeatureState:
    symbols: dict[tuple[Market, str], SymbolFeatureState] = field(default_factory=dict)
    last_seq: int = 0

    def get(self, market: Market, symbol: str) -> SymbolFeatureState:
        key = (market, symbol)
        st = self.symbols.get(key)
        if st is None:
            st = SymbolFeatureState(symbol=symbol)
            self.symbols[key] = st
        return st


class FeatureEngine:
    """Stateless pure-causal operator transforming (FeatureState, Event) -> FeatureVector | None."""

    def __init__(
        self,
        *,
        volume_clock_threshold: float = 10.0,
        sweep_gap_ns: int = 50_000_000,
        strict_receive_time: bool = False,
    ) -> None:
        self._vol_thresh = volume_clock_threshold
        self._sweep_gap_ns = sweep_gap_ns
        self._strict_receive_time = strict_receive_time
        self.skipped_missing_receive_time_count = 0

    def on_health(self, state: FeatureState, health: StreamHealthEvent) -> None:
        st = state.get(health.market, health.symbol)
        state.last_seq = max(state.last_seq, health.delivery_seq)
        if health.status in ("GAP", "STALE", "DEGRADED", "CLOSED", "STOPPED"):
            st.stream_health[health.stream] = False
            st.stream_reasons[health.stream] = f"{health.status}:{health.reason}"
            st.health_epoch += 1
            if health.stream in (Stream.DIFF_DEPTH, Stream.ORDERBOOK):
                st.depth_bids.clear()
                st.depth_asks.clear()
                st.depth_synced = False
                st.last_book_update_id = None
            if health.stream in (Stream.DIFF_DEPTH, Stream.ORDERBOOK, Stream.BOOK_TICKER):
                st.health_valid = False
                st.health_reason = f"{health.stream.value}:{health.status}:{health.reason}"
                st.best_bid_price = None
                st.best_bid_qty = None
                st.best_ask_price = None
                st.best_ask_qty = None
                st.prev_bid_price = None
                st.prev_bid_qty = None
                st.prev_ask_price = None
                st.prev_ask_qty = None
                st.prev_mid_for_return = None
                st.rolling_ofi.clear()
                st.resting_adds.clear()
                st.resting_cancels.clear()
        elif health.status == "LIVE":
            st.stream_health[health.stream] = True
            st.stream_reasons[health.stream] = "OK"
            # Do NOT clear a bad book/depth block merely because an unrelated stream (e.g. AGG_TRADE) reports LIVE.
            if health.stream in (Stream.BOOK_TICKER, Stream.ORDERBOOK):
                book_bad = any(
                    st.stream_health.get(s, True) is False
                    for s in (Stream.DIFF_DEPTH, Stream.BOOK_TICKER, Stream.ORDERBOOK)
                )
                if not book_bad:
                    st.health_valid = True
                    st.health_reason = "OK"

    def _update_klines(self, st: SymbolFeatureState, ts_ns: int, price: float, qty: float) -> None:
        b1 = ts_ns // 1_000_000_000
        b5 = ts_ns // 5_000_000_000
        if st.kline_1s is None or st.kline_1s.bucket_ns != b1:
            st.kline_1s = _KlineBar(b1, price, price, price, price, qty, 1)
        else:
            st.kline_1s.high = max(st.kline_1s.high, price)
            st.kline_1s.low = min(st.kline_1s.low, price)
            st.kline_1s.close = price
            st.kline_1s.volume += qty
            st.kline_1s.trades += 1
        if st.kline_5s is None or st.kline_5s.bucket_ns != b5:
            st.kline_5s = _KlineBar(b5, price, price, price, price, qty, 1)
        else:
            st.kline_5s.high = max(st.kline_5s.high, price)
            st.kline_5s.low = min(st.kline_5s.low, price)
            st.kline_5s.close = price
            st.kline_5s.volume += qty
            st.kline_5s.trades += 1

    def _update_bbo_metrics(
        self,
        st: SymbolFeatureState,
        ts_ns: int,
        bid_p: Decimal,
        bid_q: Decimal,
        ask_p: Decimal,
        ask_q: Decimal,
    ) -> None:
        st.best_bid_price = bid_p
        st.best_bid_qty = bid_q
        st.best_ask_price = ask_p
        st.best_ask_qty = ask_q

        bp = float(bid_p)
        bq = float(bid_q)
        ap = float(ask_p)
        aq = float(ask_q)

        # Crossed book check (>= 0 spread check matches Projection CROSSED_BOOK contract!)
        if bp >= ap:
            st.health_valid = False
            st.health_reason = "CROSSED_BOOK"
        elif st.health_reason == "CROSSED_BOOK":
            st.health_valid = True
            st.health_reason = "OK"

        # Cont's OFI increment at top level
        ofi_delta = 0.0
        if st.prev_bid_price is not None and st.prev_bid_qty is not None:
            if bp > st.prev_bid_price:
                ofi_delta += bq
            elif bp == st.prev_bid_price:
                ofi_delta += bq - st.prev_bid_qty
            else:
                ofi_delta -= st.prev_bid_qty
        if st.prev_ask_price is not None and st.prev_ask_qty is not None:
            if ap < st.prev_ask_price:
                ofi_delta -= aq
            elif ap == st.prev_ask_price:
                ofi_delta -= aq - st.prev_ask_qty
            else:
                ofi_delta += st.prev_ask_qty

        st.last_ofi = ofi_delta
        st.rolling_ofi.append(ofi_delta)
        st.prev_bid_price, st.prev_bid_qty = bp, bq
        st.prev_ask_price, st.prev_ask_qty = ap, aq

        # Resting add/cancel proxy for R1
        add = max(ofi_delta, 0.0)
        cancel = max(-ofi_delta, 0.0)
        st.resting_adds.append(add)
        st.resting_cancels.append(cancel)

        mid = 0.5 * (bp + ap)
        if st.prev_mid_for_return is not None and st.prev_mid_for_return > 0 and mid > 0:
            st.log_returns.append(math.log(mid / st.prev_mid_for_return))
        st.prev_mid_for_return = mid
        self._update_klines(st, ts_ns, mid, 0.0)

    def _prune_liq_window(self, st: SymbolFeatureState, ts_ns: int) -> None:
        while st.liq_events_window and ts_ns - st.liq_events_window[0] > 60_000_000_000:
            st.liq_events_window.popleft()

    def update(self, state: FeatureState, event: MarketEvent) -> FeatureVector | None:
        """Pure causal state transition driven exclusively by delivered event + current state."""
        ts_ns = _event_ts_ns(event, strict_receive_time=self._strict_receive_time)
        if ts_ns is None:
            self.skipped_missing_receive_time_count += 1
            return None
        state.last_seq = max(state.last_seq, event.delivery_seq)
        st = state.get(event.market, event.symbol)
        # Always evict expired 60s liquidations at decision/event timestamp, even when only quotes/trades arrive.
        self._prune_liq_window(st, ts_ns)
        bad_flags = _is_bad_quality_flags(getattr(event, "quality_flags", ()))

        if isinstance(event, BookTickerEvent):
            if bad_flags:
                st.stream_health[Stream.BOOK_TICKER] = False
                st.stream_reasons[Stream.BOOK_TICKER] = "QUALITY_FLAG"
                st.health_epoch += 1
                st.health_valid = False
                st.health_reason = "book_ticker:QUALITY_FLAG"
                st.best_bid_price = st.best_bid_qty = st.best_ask_price = st.best_ask_qty = None
                st.rolling_ofi.clear()
                return self.snapshot(state, event.market, event.symbol, event.delivery_seq, ts_ns)
            # An ordinary BookTickerEvent must NOT silently clear an explicit GAP/CLOSED/STOPPED block;
            # only an explicit LIVE recovery event heals a GAP stream.
            bt_reason = st.stream_reasons.get(Stream.BOOK_TICKER, "OK")
            if st.stream_health.get(Stream.BOOK_TICKER, True) is False and bt_reason.startswith(
                ("GAP:", "CLOSED:", "STOPPED:", "QUALITY_FLAG")
            ):
                st.health_valid = False
                return self.snapshot(state, event.market, event.symbol, event.delivery_seq, ts_ns)
            st.stream_health[Stream.BOOK_TICKER] = True
            st.had_book_before = True
            if not st.stream_reasons.get(Stream.DIFF_DEPTH, "OK").startswith(("GAP:", "STALE:")):
                if st.health_reason.startswith(("STALE:", "book_ticker:STALE:")):
                    st.health_valid = True
                    st.health_reason = "OK"
            if st.stream_health.get(Stream.DIFF_DEPTH, True) is False:
                st.health_valid = False
            self._update_bbo_metrics(
                st,
                ts_ns,
                event.best_bid_price,
                event.best_bid_quantity,
                event.best_ask_price,
                event.best_ask_quantity,
            )
        elif isinstance(event, OrderBookSnapshotEvent):
            if bad_flags:
                st.stream_health[Stream.DIFF_DEPTH] = False
                st.depth_synced = False
                st.last_book_update_id = None
                st.depth_bids.clear()
                st.depth_asks.clear()
                st.health_valid = False
                st.health_reason = "diff_depth:BAD_SNAPSHOT"
                return self.snapshot(state, event.market, event.symbol, event.delivery_seq, ts_ns)
            st.depth_bids = {p: q for p, q in event.bids if q > 0}
            st.depth_asks = {p: q for p, q in event.asks if q > 0}
            st.stream_health[Stream.DIFF_DEPTH] = True
            st.stream_reasons[Stream.DIFF_DEPTH] = "OK"
            st.depth_synced = True
            st.last_book_update_id = int(event.last_update_id)
            st.had_book_before = True
            st.health_valid = True
            st.health_reason = "OK"
            if st.depth_bids and st.depth_asks:
                bb = max(st.depth_bids)
                ba = min(st.depth_asks)
                self._update_bbo_metrics(st, ts_ns, bb, st.depth_bids[bb], ba, st.depth_asks[ba])
        elif isinstance(event, DepthUpdateEvent):
            # Refuse to apply deltas on unhealthy/unsynced book or after bad quality flags!
            if (
                bad_flags
                or st.stream_health.get(Stream.DIFF_DEPTH, True) is False
                or (not st.depth_synced and st.had_book_before)
            ):
                st.stream_health[Stream.DIFF_DEPTH] = False
                st.depth_synced = False
                st.last_book_update_id = None
                st.depth_bids.clear()
                st.depth_asks.clear()
                st.best_bid_price = st.best_bid_qty = st.best_ask_price = st.best_ask_qty = None
                st.health_valid = False
                if bad_flags:
                    st.health_reason = f"diff_depth:QUALITY:{','.join(event.quality_flags)}"
                return self.snapshot(state, event.market, event.symbol, event.delivery_seq, ts_ns)
            if st.last_book_update_id is not None and int(event.first_update_id) > st.last_book_update_id + 1:
                st.stream_health[Stream.DIFF_DEPTH] = False
                st.depth_synced = False
                st.last_book_update_id = None
                st.depth_bids.clear()
                st.depth_asks.clear()
                st.best_bid_price = st.best_bid_qty = st.best_ask_price = st.best_ask_qty = None
                st.health_valid = False
                st.health_reason = "diff_depth:SEQUENCE_GAP"
                return self.snapshot(state, event.market, event.symbol, event.delivery_seq, ts_ns)
            for p, q in event.bids:
                if q == 0:
                    st.depth_bids.pop(p, None)
                else:
                    st.depth_bids[p] = q
            for p, q in event.asks:
                if q == 0:
                    st.depth_asks.pop(p, None)
                else:
                    st.depth_asks[p] = q
            st.last_book_update_id = int(event.final_update_id)
            st.had_book_before = True
            if st.depth_bids and st.depth_asks:
                bb = max(st.depth_bids)
                ba = min(st.depth_asks)
                self._update_bbo_metrics(st, ts_ns, bb, st.depth_bids[bb], ba, st.depth_asks[ba])
        elif isinstance(event, AggTradeEvent):
            px = float(event.price)
            qty = float(event.quantity)
            st.traded_vols.append(qty)
            st.trade_sizes.append(qty)
            st.volume_acc += qty
            while st.volume_acc >= self._vol_thresh:
                st.volume_acc -= self._vol_thresh
                st.volume_clock_bars += 1
            is_buy = not event.buyer_is_maker
            if (
                st.last_trade_is_buy == is_buy
                and ts_ns - st.last_trade_ts_ns <= self._sweep_gap_ns
            ):
                st.sweep_run += 1
            else:
                st.sweep_run = 1
            st.last_trade_ts_ns = ts_ns
            st.last_trade_is_buy = is_buy
            self._update_klines(st, ts_ns, px, qty)
        elif isinstance(event, MarkPriceEvent):
            st.mark_price_val = float(event.mark_price)
            st.index_price_val = float(event.index_price) if event.index_price is not None else None
            st.predicted_funding_rate = float(event.funding_rate) if event.funding_rate is not None else None
            st.next_funding_time_ms = int(event.next_funding_time_ms) if event.next_funding_time_ms is not None else None
            st.funding_rate = float(event.funding_rate)
            idx_p = float(event.index_price)
            if idx_p > 0:
                st.basis_bps = ((float(event.mark_price) - idx_p) / idx_p) * 10_000.0
        elif isinstance(event, LiquidationEvent):
            st.liq_events_window.append(ts_ns)
            self._prune_liq_window(st, ts_ns)
        elif isinstance(event, ReferenceObservationEvent):
            # Track settled funding separately from predicted rate; preserve first_seen & revision without mutating past rows
            st.last_reference_first_seen_ns = ts_ns
            st.reference_revision += 1
            if event.funding_rate_settled is not None:
                st.settled_funding_rate = float(event.funding_rate_settled)
                st.funding_rate = float(event.funding_rate_settled)
            return None

        return self.snapshot(state, event.market, event.symbol, event.delivery_seq, ts_ns)

    def snapshot(
        self,
        state: FeatureState,
        market: Market,
        symbol: str,
        delivery_seq: int,
        ts_ns: int,
    ) -> FeatureVector | None:
        st = state.get(market, symbol)
        if (
            st.best_bid_price is None
            or st.best_bid_qty is None
            or st.best_ask_price is None
            or st.best_ask_qty is None
        ):
            if not st.health_valid and st.had_book_before:
                return FeatureVector(
                    delivery_seq=delivery_seq,
                    timestamp_ns=ts_ns,
                    market=market.value,
                    symbol=symbol,
                    health_valid=False,
                    mid_price=0.0,
                    spread_bps=0.0,
                    microprice=0.0,
                    bbo_imbalance=0.0,
                    ofi=0.0,
                    net_limit_flow=0.0,
                    pcvr=0.0,
                    sweep_cluster=float(st.sweep_run),
                    fragmentation=0.0,
                    fsi=abs(st.funding_rate) * 10_000.0 + abs(st.basis_bps) + float(len(st.liq_events_window)),
                    j_engine=0.0,
                    volume_clock_bars=st.volume_clock_bars,
                    kline_1s_close=st.kline_1s.close if st.kline_1s is not None else 0.0,
                    kline_5s_close=st.kline_5s.close if st.kline_5s is not None else 0.0,
                )
            return None

        bp = float(st.best_bid_price)
        bq = float(st.best_bid_qty)
        ap = float(st.best_ask_price)
        aq = float(st.best_ask_qty)
        mid = 0.5 * (bp + ap)
        spread_bps = ((ap - bp) / mid) * 10_000.0 if mid > 0 else 0.0
        denom = bq + aq
        microprice = ((bp * aq + ap * bq) / denom) if denom > 0 else mid
        imbalance = ((bq - aq) / denom) if denom > 0 else 0.0
        ofi_sum = float(sum(st.rolling_ofi))

        net_limit = float(sum(st.resting_adds) - sum(st.resting_cancels))
        t_vol = float(sum(st.traded_vols))
        pcvr = (net_limit / t_vol) if t_vol > 1e-12 else 0.0

        frag = (
            float(len(st.trade_sizes)) / float(sum(st.trade_sizes))
            if st.trade_sizes and sum(st.trade_sizes) > 1e-12
            else 0.0
        )
        # FSI proxy combining funding (scaled to bps), basis bps, and throttled liquidation rate
        fsi = abs(st.funding_rate) * 10_000.0 + abs(st.basis_bps) + float(len(st.liq_events_window))

        # R6 J_engine: (RV - BV) / RV using causal log returns
        j_val = 0.0
        if len(st.log_returns) >= 4:
            rets = list(st.log_returns)
            rv = sum(r * r for r in rets)
            bv = (math.pi / 2.0) * sum(abs(rets[i]) * abs(rets[i - 1]) for i in range(1, len(rets)))
            if rv > 1e-18:
                j_val = max(0.0, (rv - bv) / rv)

        k1 = st.kline_1s.close if st.kline_1s is not None else mid
        k5 = st.kline_5s.close if st.kline_5s is not None else mid
        return FeatureVector(
            delivery_seq=delivery_seq,
            timestamp_ns=ts_ns,
            market=market.value,
            symbol=symbol,
            health_valid=st.health_valid,
            mid_price=mid,
            spread_bps=spread_bps,
            microprice=microprice,
            bbo_imbalance=imbalance,
            ofi=ofi_sum,
            net_limit_flow=net_limit,
            pcvr=pcvr,
            sweep_cluster=float(st.sweep_run),
            fragmentation=frag,
            fsi=fsi,
            j_engine=j_val,
            volume_clock_bars=st.volume_clock_bars,
            kline_1s_close=k1,
            kline_5s_close=k5,
        )
