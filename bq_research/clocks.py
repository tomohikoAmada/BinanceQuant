"""Unified visible-time clock resolution for M-NT4.5 freezing, features, training, and backtesting."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from bq_feed.events import (
    FeedEvent,
    ReferenceObservationEvent,
    StreamHealthEvent,
)

DEFAULT_VISION_DELAY_NS = 50_000_000  # 50 ms scenario-20261130-v1 baseline proxy

VALID_CLOCK_POLICIES = frozenset(
    {
        "recorder_receive_utc_ns",
        "strategy_visible",
        "vision_trade_proxy",
        "exchange_event_diagnostic",
    }
)


def validate_clock_policy(clock_policy: str | None) -> str:
    """Strictly validate clock_policy enum; reject unknown clock names instead of silently falling back."""
    policy = str(clock_policy or "recorder_receive_utc_ns").strip()
    if policy not in VALID_CLOCK_POLICIES:
        raise ValueError(
            f"Unsupported clock_policy {clock_policy!r}; expected one of {sorted(VALID_CLOCK_POLICIES)}"
        )
    return policy


@dataclass(frozen=True, slots=True)
class ResolvedEventClock:
    """Point-in-time clock resolution separating exchange time, local receive, first observe, and visibility."""

    visible_ns: int | None
    exchange_ts_ns: int | None
    receive_ns: int | None
    first_observed_ns: int | None
    clock_quality: str
    clock_policy: str


def _positive_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    iv = int(val)
    return iv if iv > 0 else None


def _extract_exchange_ts_ns(ev: FeedEvent) -> int | None:
    for attr in ("exchange_transaction_time_ns", "trade_time_ns", "exchange_event_time_ns"):
        val = _positive_int(getattr(ev, attr, None))
        if val is not None:
            return val
    for attr in ("exchange_transaction_time_ms", "trade_time_ms", "order_trade_time_ms", "exchange_event_time_ms", "source_time_ms"):
        val = _positive_int(getattr(ev, attr, None))
        if val is not None:
            return val * 1_000_000
    return None


def resolve_event_clock(
    ev: FeedEvent,
    *,
    clock_policy: str = "recorder_receive_utc_ns",
    vision_delay_ns: int = DEFAULT_VISION_DELAY_NS,
) -> ResolvedEventClock:
    """Resolve canonical visibility timestamp and provenance metadata under one shared policy.

    - StreamHealthEvent: uses observed_time_utc_ns.
    - ReferenceObservationEvent: uses local receive_time_utc_ns or observe_time_utc_ns (NEVER leaks
      future observe_time past window end, and NEVER invents local visibility from source_time_ms
      when both receive and observe timestamps are absent).
    - Market events:
      - `recorder_receive_utc_ns` / `strategy_visible`: requires local receive_time_utc_ns.
      - `vision_trade_proxy`: uses receive_time_utc_ns if already populated (e.g. by Vision parser),
        else exchange_ts_ns + vision_delay_ns.
      - `exchange_event_diagnostic`: prefers exchange_ts_ns, falling back to receive_time_utc_ns.
    """
    policy = validate_clock_policy(clock_policy)
    if isinstance(ev, StreamHealthEvent):
        obs = _positive_int(ev.observed_time_utc_ns)
        return ResolvedEventClock(
            visible_ns=obs,
            exchange_ts_ns=None,
            receive_ns=obs,
            first_observed_ns=obs,
            clock_quality="health_observed" if obs is not None else "unknown",
            clock_policy=policy,
        )

    exch_ns = _extract_exchange_ts_ns(ev)
    recv_ns = _positive_int(getattr(ev, "receive_time_utc_ns", None))

    if isinstance(ev, ReferenceObservationEvent):
        obs_ns = _positive_int(ev.observe_time_utc_ns)
        first_obs = obs_ns if obs_ns is not None else recv_ns
        if recv_ns is not None and obs_ns is not None:
            vis = max(recv_ns, obs_ns)
            qual = "recorded_receive_and_observe"
        elif recv_ns is not None:
            vis = recv_ns
            qual = "recorded_receive"
        elif obs_ns is not None:
            vis = obs_ns
            qual = "recorded_observe"
        else:
            vis = None
            qual = "unknown"
        return ResolvedEventClock(
            visible_ns=vis,
            exchange_ts_ns=exch_ns,
            receive_ns=recv_ns,
            first_observed_ns=first_obs,
            clock_quality=qual,
            clock_policy=policy,
        )

    if policy == "vision_trade_proxy":
        if recv_ns is not None:
            return ResolvedEventClock(
                visible_ns=recv_ns,
                exchange_ts_ns=exch_ns,
                receive_ns=recv_ns,
                first_observed_ns=recv_ns,
                clock_quality="vision_trade_proxy",
                clock_policy=policy,
            )
        if exch_ns is not None:
            prox = exch_ns + max(0, int(vision_delay_ns))
            return ResolvedEventClock(
                visible_ns=prox,
                exchange_ts_ns=exch_ns,
                receive_ns=None,
                first_observed_ns=prox,
                clock_quality="vision_trade_proxy",
                clock_policy=policy,
            )
        return ResolvedEventClock(
            visible_ns=None,
            exchange_ts_ns=None,
            receive_ns=None,
            first_observed_ns=None,
            clock_quality="unknown",
            clock_policy=policy,
        )

    if policy == "exchange_event_diagnostic":
        if exch_ns is not None:
            return ResolvedEventClock(
                visible_ns=exch_ns,
                exchange_ts_ns=exch_ns,
                receive_ns=recv_ns,
                first_observed_ns=recv_ns or exch_ns,
                clock_quality="exchange_diagnostic",
                clock_policy=policy,
            )
        # Do NOT fabricate an exchange timestamp from receive_time_utc_ns; expose missing exchange time explicitly!
        return ResolvedEventClock(
            visible_ns=None,
            exchange_ts_ns=None,
            receive_ns=recv_ns,
            first_observed_ns=recv_ns,
            clock_quality="missing_exchange_time",
            clock_policy=policy,
        )

    # Default strict policy: recorder_receive_utc_ns / strategy_visible
    if recv_ns is not None:
        return ResolvedEventClock(
            visible_ns=recv_ns,
            exchange_ts_ns=exch_ns,
            receive_ns=recv_ns,
            first_observed_ns=recv_ns,
            clock_quality="recorded_receive",
            clock_policy=policy,
        )
    return ResolvedEventClock(
        visible_ns=None,
        exchange_ts_ns=exch_ns,
        receive_ns=None,
        first_observed_ns=None,
        clock_quality="unknown",
        clock_policy=policy,
    )


def event_visible_ns(
    ev: FeedEvent,
    *,
    clock_policy: str = "recorder_receive_utc_ns",
    vision_delay_ns: int = DEFAULT_VISION_DELAY_NS,
) -> int | None:
    """Convenience wrapper returning resolved visible_ns or None when unknown."""
    return resolve_event_clock(ev, clock_policy=clock_policy, vision_delay_ns=vision_delay_ns).visible_ns


__all__ = [
    "DEFAULT_VISION_DELAY_NS",
    "VALID_CLOCK_POLICIES",
    "ResolvedEventClock",
    "event_visible_ns",
    "resolve_event_clock",
    "validate_clock_policy",
]
