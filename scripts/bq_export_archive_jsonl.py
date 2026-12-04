#!/usr/bin/env python3
"""Bounded streaming exporter: decodes verified Recorder raw .zst chunks into JSONL batch files for Workbench indexing.

Doc 22 guarantees:
- Strict `--revision-id` resolution: fails closed (`REVISION_NOT_FOUND` / `REVISION_MISMATCH`) instead of silently
  falling back to `latest.json`.
- Shared reference stream support (`um_shared` / `__GLOBAL__` `rest_observations`): filters by symbol AFTER payload decode.
- True Binance L2 Orderbook Bridge Reconstruction for `diff_depth` / `orderbook`: loads preceding `depth_snapshot`
  baselines before `start_utc_ns`, bridges USD-M (`U <= lastUpdateId <= u`, `pu == prev_u`) and Spot
  (`U <= lastUpdateId + 1 <= u`, `U == prev_u + 1`) across chunks/generations, deletes zero-qty levels, clips to
  `[start_utc_ns, end_utc_ns)` AFTER reconstruction, and NEVER emits raw unsynchronized diffs as healthy frames!
- Optional `--stream-progress` emits NDJSON batch events so Rust can ingest incrementally, bound temp disk, and cancel mid-export.
"""
from __future__ import annotations

import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sys
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from bq_feed.events import (  # noqa: E402
    DepthUpdateEvent,
    Market,
    OrderBookSnapshotEvent,
    Stream,
    StreamHealthEvent,
    event_to_dict,
)
from bq_feed.replay import _parse_market, parse_raw_record  # noqa: E402
from bq_nautilus.recorder import (  # noqa: E402
    RecorderArtifactError,
    RecorderCoverageError,
    VerifiedChunkRef,
    iter_raw_chunk_records,
    load_mcp_export_chunks,
)

_BAD_FLAGS = frozenset(
    {
        "malformed",
        "gap",
        "ws_reconnect",
        "depth_gap",
        "sequence_gap",
        "overflow",
        "dropped",
        "discontinuity",
    }
)


def _norm_market_enum(raw: str) -> Market:
    s = (raw or "").strip().lower()
    if s in ("usdm", "usd_m", "usd-m", "um_perpetual", "usd_m_perpetual", "um", "um_shared"):
        return Market.USDM
    if s in ("coinm", "coin_m", "coin-m", "cm_perpetual", "coin_m_perpetual", "cm", "cm_shared"):
        return Market.COINM
    if s in ("spot", "spot_shared"):
        return Market.SPOT
    return Market(raw.strip().upper())


def _decimal_str(d: Decimal) -> str:
    s = format(d.normalize(), "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"


class LocalOrderBookReconstructor:
    """Exact Binance USD-M and Spot local orderbook bridge reconstructor (Doc 22 §1)."""

    def __init__(self, market: Market, symbol: str, top_k: int = 20) -> None:
        self.market = market
        self.symbol = symbol
        self.top_k = top_k
        self.state: str = "UNSYNCHRONIZED"
        self.unavailability_reason: str = "UNSYNCHRONIZED_NO_BASELINE"
        self.bids: dict[Decimal, Decimal] = {}
        self.asks: dict[Decimal, Decimal] = {}
        self.last_snapshot_uid: int | None = None
        self.last_applied_uid: int | None = None
        self.bridged: bool = False
        self.last_generation: int | None = None
        self.snapshots_seen: int = 0
        self.bridges_completed: int = 0
        self._dec_cache: dict[str, Decimal] = {}

    def _dec(self, raw: str) -> Decimal:
        d = self._dec_cache.get(raw)
        if d is None:
            d = Decimal(raw)
            if len(self._dec_cache) < 65536:
                self._dec_cache[raw] = d
        return d

    def _reset(self, reason: str) -> None:
        self.state = "UNSYNCHRONIZED"
        self.unavailability_reason = reason
        self.bids.clear()
        self.asks.clear()
        self.last_snapshot_uid = None
        self.last_applied_uid = None
        self.bridged = False

    def _apply_levels(
        self,
        bids: tuple[tuple[Decimal, Decimal], ...],
        asks: tuple[tuple[Decimal, Decimal], ...],
    ) -> None:
        for px, qty in bids:
            if qty <= 0:
                self.bids.pop(px, None)
            else:
                self.bids[px] = qty
        for px, qty in asks:
            if qty <= 0:
                self.asks.pop(px, None)
            else:
                self.asks[px] = qty

    def on_snapshot(self, ev: OrderBookSnapshotEvent, *, conn_gen: int | None = None) -> None:
        if any(str(f).lower() in _BAD_FLAGS for f in (ev.quality_flags or ())):
            return
        if ev.last_update_id <= 0 or not ev.bids or not ev.asks:
            return
        self.snapshots_seen += 1
        # If already synchronized at an equal or newer update_id on the same generation, keep continuous state!
        if (
            self.bridged
            and self.last_applied_uid is not None
            and self.last_applied_uid >= ev.last_update_id
            and (conn_gen is None or self.last_generation is None or conn_gen == self.last_generation)
        ):
            return
        self.bids = {px: qty for px, qty in ev.bids if qty > 0}
        self.asks = {px: qty for px, qty in ev.asks if qty > 0}
        self.last_snapshot_uid = int(ev.last_update_id)
        self.last_applied_uid = None
        self.bridged = False
        self.state = "WAITING_BRIDGE"
        self.unavailability_reason = "WAITING_FIRST_BRIDGING_DIFF"
        if conn_gen is not None:
            self.last_generation = conn_gen

    def on_health(self, ev: StreamHealthEvent) -> None:
        if ev.status != "LIVE":
            self._reset(f"STREAM_HEALTH_{ev.status}")

    def on_raw_diff(
        self,
        *,
        payload: dict[str, Any],
        receive_time_utc_ns: int,
        quality_flags: tuple[str, ...],
        chunk_id: str,
        conn_gen: int | None = None,
        emit_frame: bool = True,
    ) -> tuple[dict[str, Any] | None, str | None]:
        """Fast streaming Decimal diff processor (avoids per-level dataclass allocations & warmup sorting)."""
        bad = [str(f) for f in quality_flags if str(f).lower() in _BAD_FLAGS]
        if bad:
            self._reset(f"QUALITY_FLAG_{bad[0].upper()}")
            return None, self.unavailability_reason

        if conn_gen is not None and self.last_generation is not None and conn_gen != self.last_generation:
            self._reset("CONNECTION_GENERATION_CHANGED")
            self.last_generation = conn_gen
        elif conn_gen is not None:
            self.last_generation = conn_gen

        if self.last_snapshot_uid is None:
            return None, self.unavailability_reason

        u_first = int(payload.get("U", 0) or 0)
        u_final = int(payload.get("u", 0) or 0)
        pu_raw = payload.get("pu")
        pu = int(pu_raw) if pu_raw is not None else None
        is_usdm = self.market in (Market.USDM, Market.COINM)

        def _apply_raw() -> None:
            dec = self._dec
            bids_map = self.bids
            asks_map = self.asks
            for p_str, q_str in payload.get("b") or ():
                px = dec(p_str)
                q = dec(q_str)
                if q <= 0:
                    bids_map.pop(px, None)
                else:
                    bids_map[px] = q
            for p_str, q_str in payload.get("a") or ():
                px = dec(p_str)
                q = dec(q_str)
                if q <= 0:
                    asks_map.pop(px, None)
                else:
                    asks_map[px] = q

        if not self.bridged:
            if is_usdm:
                if u_final < self.last_snapshot_uid:
                    return None, "PRE_SNAPSHOT_DIFF_DISCARDED"
                if not (u_first <= self.last_snapshot_uid <= u_final):
                    self._reset("BASELINE_GAP_BEFORE_FIRST_DIFF")
                    return None, self.unavailability_reason
            else:
                if u_final <= self.last_snapshot_uid:
                    return None, "PRE_SNAPSHOT_DIFF_DISCARDED"
                target_uid = self.last_snapshot_uid + 1
                if not (u_first <= target_uid <= u_final):
                    self._reset("BASELINE_GAP_BEFORE_FIRST_DIFF")
                    return None, self.unavailability_reason
            _apply_raw()
            self.bridged = True
            self.state = "SYNCHRONIZED"
            self.unavailability_reason = ""
            self.last_applied_uid = u_final
            self.bridges_completed += 1
        else:
            assert self.last_applied_uid is not None
            if u_final == self.last_applied_uid:
                if not emit_frame:
                    return None, None
                return self._emit_frame_meta(receive_time_utc_ns, payload.get("T"), payload.get("E"), chunk_id), None
            if u_final < self.last_applied_uid:
                return None, "STALE_OUT_OF_ORDER_DIFF"
            if is_usdm:
                if pu is not None and pu != self.last_applied_uid:
                    self._reset("SEQUENCE_BREAK_PU_MISMATCH")
                    return None, self.unavailability_reason
            else:
                if u_first != self.last_applied_uid + 1:
                    self._reset("SEQUENCE_BREAK_SPOT_U_MISMATCH")
                    return None, self.unavailability_reason
            _apply_raw()
            self.last_applied_uid = u_final

        if not emit_frame:
            return None, None
        frame = self._emit_frame_meta(receive_time_utc_ns, payload.get("T"), payload.get("E"), chunk_id)
        if frame is None:
            return None, "SINGLE_SIDED_OR_CROSSED_BOOK"
        return frame, None

    def _emit_frame_meta(
        self,
        receive_time_utc_ns: int,
        tx_ms: Any,
        ev_ms: Any,
        chunk_id: str,
    ) -> dict[str, Any] | None:
        if not self.bids or not self.asks:
            return None
        sorted_bids = sorted(self.bids.items(), key=lambda kv: kv[0], reverse=True)[: self.top_k]
        sorted_asks = sorted(self.asks.items(), key=lambda kv: kv[0])[: self.top_k]
        if not sorted_bids or not sorted_asks:
            return None
        best_bid, best_bid_qty = sorted_bids[0]
        best_ask, best_ask_qty = sorted_asks[0]
        if best_bid_qty <= 0 or best_ask_qty <= 0 or best_bid >= best_ask:
            return None
        mid = (best_bid + best_ask) / Decimal("2")
        spread = best_ask - best_bid
        exch_ts_ns: int | None = None
        if tx_ms is not None and int(tx_ms) > 0:
            exch_ts_ns = int(tx_ms) * 1_000_000
        elif ev_ms is not None and int(ev_ms) > 0:
            exch_ts_ns = int(ev_ms) * 1_000_000
        frame: dict[str, Any] = {
            "record_type": "orderbook_frame",
            "event_type": "orderbook_frame",
            "stream": "orderbook",
            "market": self.market.value,
            "symbol": self.symbol,
            "receive_time_utc_ns": int(receive_time_utc_ns),
            "update_id": int(self.last_applied_uid or 0),
            "state": "SYNCHRONIZED",
            "book_state": "SYNCHRONIZED",
            "mid_price": _decimal_str(mid),
            "spread": _decimal_str(spread),
            "bids": [[_decimal_str(px), _decimal_str(qty)] for px, qty in sorted_bids],
            "asks": [[_decimal_str(px), _decimal_str(qty)] for px, qty in sorted_asks],
            "source": "l2_reconstructed",
            "source_chunk_id": chunk_id,
        }
        if exch_ts_ns is not None:
            frame["event_time_utc_ns"] = exch_ts_ns
        return frame

    def on_diff(
        self,
        ev: DepthUpdateEvent,
        *,
        chunk_id: str,
        conn_gen: int | None = None,
    ) -> tuple[dict[str, Any] | None, str | None]:
        """Process one DepthUpdateEvent. Returns (synchronized_frame_dict | None, unavailability_reason | None)."""
        bad = [str(f) for f in (ev.quality_flags or ()) if str(f).lower() in _BAD_FLAGS]
        if bad:
            self._reset(f"QUALITY_FLAG_{bad[0].upper()}")
            return None, self.unavailability_reason

        if conn_gen is not None and self.last_generation is not None and conn_gen != self.last_generation:
            self._reset("CONNECTION_GENERATION_CHANGED")
            self.last_generation = conn_gen
        elif conn_gen is not None:
            self.last_generation = conn_gen

        if self.last_snapshot_uid is None:
            return None, self.unavailability_reason

        u_first = int(ev.first_update_id)
        u_final = int(ev.final_update_id)
        pu = int(ev.previous_final_update_id) if ev.previous_final_update_id is not None else None
        is_usdm = self.market in (Market.USDM, Market.COINM)

        if not self.bridged:
            if is_usdm:
                if u_final < self.last_snapshot_uid:
                    return None, "PRE_SNAPSHOT_DIFF_DISCARDED"
                if not (u_first <= self.last_snapshot_uid <= u_final):
                    self._reset("BASELINE_GAP_BEFORE_FIRST_DIFF")
                    return None, self.unavailability_reason
            else:
                if u_final <= self.last_snapshot_uid:
                    return None, "PRE_SNAPSHOT_DIFF_DISCARDED"
                target_uid = self.last_snapshot_uid + 1
                if not (u_first <= target_uid <= u_final):
                    self._reset("BASELINE_GAP_BEFORE_FIRST_DIFF")
                    return None, self.unavailability_reason
            self._apply_levels(ev.bids, ev.asks)
            self.bridged = True
            self.state = "SYNCHRONIZED"
            self.unavailability_reason = ""
            self.last_applied_uid = u_final
            self.bridges_completed += 1
        else:
            assert self.last_applied_uid is not None
            if u_final == self.last_applied_uid:
                # Duplicate retransmission of the exact same update_id
                return self._emit_frame(ev, chunk_id), None
            if u_final < self.last_applied_uid:
                return None, "STALE_OUT_OF_ORDER_DIFF"
            if is_usdm:
                if pu is not None and pu != self.last_applied_uid:
                    self._reset("SEQUENCE_BREAK_PU_MISMATCH")
                    return None, self.unavailability_reason
            else:
                if u_first != self.last_applied_uid + 1:
                    self._reset("SEQUENCE_BREAK_SPOT_U_MISMATCH")
                    return None, self.unavailability_reason
            self._apply_levels(ev.bids, ev.asks)
            self.last_applied_uid = u_final

        frame = self._emit_frame(ev, chunk_id)
        if frame is None:
            return None, "SINGLE_SIDED_OR_CROSSED_BOOK"
        return frame, None

    def _emit_frame(self, ev: DepthUpdateEvent, chunk_id: str) -> dict[str, Any] | None:
        if not self.bids or not self.asks:
            return None
        sorted_bids = sorted(self.bids.items(), key=lambda kv: kv[0], reverse=True)[: self.top_k]
        sorted_asks = sorted(self.asks.items(), key=lambda kv: kv[0])[: self.top_k]
        if not sorted_bids or not sorted_asks:
            return None
        best_bid, best_bid_qty = sorted_bids[0]
        best_ask, best_ask_qty = sorted_asks[0]
        if best_bid_qty <= 0 or best_ask_qty <= 0 or best_bid >= best_ask:
            return None
        mid = (best_bid + best_ask) / Decimal("2")
        spread = best_ask - best_bid
        exch_ts_ns: int | None = None
        if ev.exchange_transaction_time_ms is not None and ev.exchange_transaction_time_ms > 0:
            exch_ts_ns = int(ev.exchange_transaction_time_ms) * 1_000_000
        elif ev.exchange_event_time_ms is not None and ev.exchange_event_time_ms > 0:
            exch_ts_ns = int(ev.exchange_event_time_ms) * 1_000_000
        frame: dict[str, Any] = {
            "record_type": "orderbook_frame",
            "event_type": "orderbook_frame",
            "stream": "orderbook",
            "market": self.market.value,
            "symbol": self.symbol,
            "receive_time_utc_ns": int(ev.receive_time_utc_ns or 0),
            "update_id": int(self.last_applied_uid or 0),
            "state": "SYNCHRONIZED",
            "book_state": "SYNCHRONIZED",
            "mid_price": _decimal_str(mid),
            "spread": _decimal_str(spread),
            "bids": [[_decimal_str(px), _decimal_str(qty)] for px, qty in sorted_bids],
            "asks": [[_decimal_str(px), _decimal_str(qty)] for px, qty in sorted_asks],
            "source": "l2_reconstructed",
            "source_chunk_id": chunk_id,
        }
        if exch_ts_ns is not None:
            frame["event_time_utc_ns"] = exch_ts_ns
        return frame


def _resolve_revision_manifest(rec_root: Path, requested_revision_id: str | None) -> tuple[Path | None, str, str]:
    """Resolve and strictly verify manifest.json for the requested revision (NEVER silent fallback!)."""
    if requested_revision_id:
        req = str(requested_revision_id).strip()
        cand = rec_root / "revisions" / req / "manifest.json"
        if cand.is_file():
            raw = cand.read_bytes()
            doc = json.loads(raw.decode("utf-8"))
            actual_rev = str(doc.get("revision_id") or "")
            if actual_rev and actual_rev != req:
                raise RecorderArtifactError(f"REVISION_MISMATCH: manifest at {cand} has revision_id={actual_rev}, expected {req}")
            return cand, req, hashlib.sha256(raw).hexdigest()
        latest_path = rec_root / "latest.json"
        if latest_path.is_file():
            latest = json.loads(latest_path.read_text(encoding="utf-8"))
            if str(latest.get("revision_id") or "") == req:
                mp = rec_root / str(latest["manifest_rel_path"])
                if mp.is_file():
                    raw = mp.read_bytes()
                    return mp, req, hashlib.sha256(raw).hexdigest()
        raise FileNotFoundError(f"REVISION_NOT_FOUND: requested revision '{req}' does not exist under {rec_root / 'revisions'}")

    latest_path = rec_root / "latest.json"
    if not latest_path.is_file():
        raise FileNotFoundError(f"Missing latest.json under {rec_root}")
    latest = json.loads(latest_path.read_text(encoding="utf-8"))
    mp = rec_root / str(latest["manifest_rel_path"])
    raw = mp.read_bytes()
    doc = json.loads(raw.decode("utf-8"))
    return mp, str(doc.get("revision_id") or latest.get("revision_id") or ""), hashlib.sha256(raw).hexdigest()


def _load_l2_bridge_chunks(
    rec_root: Path,
    rev_manifest_path: Path | None,
    mkt: Market,
    sym: str,
    start_utc_ns: int | None,
    end_utc_ns: int | None,
) -> list[VerifiedChunkRef]:
    """Load diff_depth + preceding rest_observations depth_snapshot baseline chunks needed for continuous bridge."""
    # Look back up to 24h before start_utc_ns for the latest valid baseline depth_snapshot chunk.
    lookback_start = max(0, int(start_utc_ns) - 24 * 3600 * 1_000_000_000) if start_utc_ns is not None else None
    rest_refs = load_mcp_export_chunks(
        rec_root,
        revision_manifest_path=rev_manifest_path,
        market_filter={mkt},
        symbol_filter={sym},
        stream_filter={Stream.REFERENCE_DATA.value},
        min_utc_ns=lookback_start,
        max_utc_ns=end_utc_ns,
        allow_partial_cache=True,
        verify_index_sha=True,
    )
    # Find the latest rest_observations depth_snapshot <= start_utc_ns (check spanning in-window chunks first!)
    baseline_min_ns = start_utc_ns
    selected_rest: list[VerifiedChunkRef] = []
    if start_utc_ns is not None:
        in_win_rest = [r for r in rest_refs if r.receive_max_ns is None or r.receive_max_ns >= start_utc_ns]
        pre_rest = [r for r in rest_refs if r.receive_max_ns is not None and r.receive_max_ns < start_utc_ns]
        selected_rest.extend(in_win_rest)

        def _latest_snap_before(cand: VerifiedChunkRef, cutoff_ns: int) -> int | None:
            latest_ts: int | None = None
            for env in iter_raw_chunk_records(cand, verify_hashes=True):
                if env.receive_time_utc_ns > cutoff_ns:
                    continue
                if env.symbol not in ("__GLOBAL__", "__MIXED__") and env.symbol.upper() != sym:
                    continue
                parsed = parse_raw_record(
                    market=_parse_market(env.market),
                    symbol=env.symbol,
                    stream=env.stream,
                    raw_payload=env.raw_payload,
                    receive_time_utc_ns=env.receive_time_utc_ns,
                    receive_monotonic_ns=env.receive_monotonic_ns,
                    quality_flags=env.capture_flags,
                    source="recorder",
                )
                items = parsed if isinstance(parsed, list) else ([parsed] if parsed is not None else [])
                for it in items:
                    if isinstance(it, OrderBookSnapshotEvent) and it.symbol.upper() == sym and it.last_update_id > 0:
                        if latest_ts is None or env.receive_time_utc_ns > latest_ts:
                            latest_ts = env.receive_time_utc_ns
            return latest_ts

        # 1) Check in-window/spanning chunks that start before start_utc_ns first!
        spanning = [r for r in in_win_rest if r.receive_min_ns is None or r.receive_min_ns <= start_utc_ns]
        spanning.sort(key=lambda r: (r.receive_max_ns or 0, r.created_at_utc_ns), reverse=True)
        found_baseline_ts: int | None = None
        for cand in spanning:
            ts = _latest_snap_before(cand, start_utc_ns)
            if ts is not None:
                found_baseline_ts = ts
                break

        # 2) Only if no snapshot <= start_utc_ns exists in spanning chunks, look back into pre_rest.
        if found_baseline_ts is None:
            pre_rest.sort(key=lambda r: (r.receive_max_ns or 0, r.created_at_utc_ns), reverse=True)
            for cand in pre_rest:
                ts = _latest_snap_before(cand, start_utc_ns)
                if ts is not None:
                    selected_rest.append(cand)
                    found_baseline_ts = ts
                    break

        if found_baseline_ts is not None:
            baseline_min_ns = min(baseline_min_ns, found_baseline_ts)
    else:
        selected_rest = rest_refs

    diff_refs = load_mcp_export_chunks(
        rec_root,
        revision_manifest_path=rev_manifest_path,
        market_filter={mkt},
        symbol_filter={sym},
        stream_filter={Stream.DIFF_DEPTH.value},
        min_utc_ns=baseline_min_ns,
        max_utc_ns=end_utc_ns,
        allow_partial_cache=True,
        verify_index_sha=True,
    )
    by_id: dict[str, VerifiedChunkRef] = {}
    for r in selected_rest + diff_refs:
        by_id[r.chunk_id] = r
    return sorted(by_id.values(), key=lambda r: (r.receive_min_ns or r.created_at_utc_ns, r.chunk_id))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--data-root", required=True, type=Path)
    ap.add_argument("--out-dir", required=True, type=Path)
    ap.add_argument("--revision-id", default=None)
    ap.add_argument("--market", required=True)
    ap.add_argument("--symbol", required=True)
    ap.add_argument("--streams", default="")
    ap.add_argument("--start-utc-ns", type=int, default=None)
    ap.add_argument("--end-utc-ns", type=int, default=None)
    ap.add_argument("--batch-rows", type=int, default=50_000)
    ap.add_argument("--require-complete", action="store_true")
    ap.add_argument("--stream-progress", action="store_true")
    args = ap.parse_args(argv)

    rec_root = args.data_root
    if (rec_root / "recorder" / "latest.json").is_file() and not (rec_root / "latest.json").is_file():
        rec_root = rec_root / "recorder"

    try:
        rev_manifest_path, resolved_rev_id, manifest_sha256 = _resolve_revision_manifest(rec_root, args.revision_id)
    except (FileNotFoundError, RecorderArtifactError) as exc:
        err_msg = str(exc)
        code = "REVISION_NOT_FOUND" if "REVISION_NOT_FOUND" in err_msg else "REVISION_MISMATCH"
        print(
            json.dumps(
                {
                    "status": "ERROR",
                    "code": code,
                    "requested_revision_id": args.revision_id,
                    "error": err_msg,
                },
                separators=(",", ":"),
            ),
            file=sys.stderr,
        )
        return 2

    mkt = _norm_market_enum(args.market)
    sym = args.symbol.strip().upper()
    raw_streams = [s.strip() for s in args.streams.split(",") if s.strip()]
    want_l2 = any(s in ("diff_depth", "depth_update", "orderbook", "orderbook_snapshot") for s in raw_streams)
    non_l2_streams = [s for s in raw_streams if s not in ("diff_depth", "depth_update", "orderbook", "orderbook_snapshot")]

    coverage: dict[str, Any] = {}
    refs: list[VerifiedChunkRef] = []
    if non_l2_streams or not raw_streams:
        try:
            refs = load_mcp_export_chunks(
                rec_root,
                revision_manifest_path=rev_manifest_path,
                market_filter={mkt},
                symbol_filter={sym},
                stream_filter=set(non_l2_streams) if non_l2_streams else None,
                min_utc_ns=args.start_utc_ns,
                max_utc_ns=args.end_utc_ns,
                allow_partial_cache=not args.require_complete,
                verify_index_sha=True,
                coverage_out=coverage,
            )
        except (RecorderCoverageError, RecorderArtifactError) as exc:
            print(
                json.dumps(
                    {
                        "status": "ERROR",
                        "code": "INSUFFICIENT_COVERAGE" if isinstance(exc, RecorderCoverageError) else "INTEGRITY_ERROR",
                        "revision_id": resolved_rev_id,
                        "error": str(exc),
                        "coverage": getattr(exc, "coverage", coverage),
                    },
                    separators=(",", ":"),
                ),
                file=sys.stderr,
            )
            return 3

    args.out_dir.mkdir(parents=True, exist_ok=True)
    batch_files: list[str] = []
    batch_idx = 0
    rows_in_batch = 0
    total_rows = 0
    fh = None
    cur_batch_path: Path | None = None

    def _flush_current_batch() -> None:
        nonlocal fh, cur_batch_path, rows_in_batch
        if fh is not None:
            fh.close()
            fh = None
            if args.stream_progress and cur_batch_path is not None and rows_in_batch > 0:
                print(
                    json.dumps(
                        {
                            "type": "batch",
                            "batch_index": batch_idx,
                            "path": str(cur_batch_path),
                            "rows": rows_in_batch,
                            "total_rows": total_rows,
                        },
                        separators=(",", ":"),
                    ),
                    flush=True,
                )
            cur_batch_path = None
            rows_in_batch = 0

    def _write_row(obj_dict: dict[str, Any]) -> None:
        nonlocal batch_idx, rows_in_batch, total_rows, fh, cur_batch_path
        if fh is None or rows_in_batch >= args.batch_rows:
            _flush_current_batch()
            batch_idx += 1
            rows_in_batch = 0
            cur_batch_path = args.out_dir / f"batch_{batch_idx:05d}.jsonl"
            batch_files.append(str(cur_batch_path))
            fh = cur_batch_path.open("w", encoding="utf-8")
        fh.write(json.dumps(obj_dict, separators=(",", ":")) + "\n")
        rows_in_batch += 1
        total_rows += 1

    l2_stats: dict[str, Any] = {
        "requested": want_l2,
        "bridge_chunks_loaded": 0,
        "snapshots_seen": 0,
        "bridges_completed": 0,
        "diffs_in_window": 0,
        "frames_synchronized": 0,
        "unavailable_by_reason": {},
    }
    chunks_decoded = 0

    try:
        # 1) Non-L2 streams (agg_trade, book_ticker, mark_price, liquidation, reference_data)
        for chunk in refs:
            if chunk.stream in ("diff_depth", "depth_update"):
                # Never dump raw unsynchronized diffs directly! Handled exclusively by L2 bridge below.
                continue
            chunks_decoded += 1
            for env in iter_raw_chunk_records(chunk, verify_hashes=True):
                if args.start_utc_ns is not None and env.receive_time_utc_ns < args.start_utc_ns:
                    continue
                if args.end_utc_ns is not None and env.receive_time_utc_ns >= args.end_utc_ns:
                    continue
                # Allow __GLOBAL__/__MIXED__ shared carrier envelopes through to payload decode!
                if env.symbol not in ("__GLOBAL__", "__MIXED__") and env.symbol.upper() != sym:
                    continue
                ev = parse_raw_record(
                    market=_parse_market(env.market),
                    symbol=env.symbol,
                    stream=env.stream,
                    raw_payload=env.raw_payload,
                    receive_time_utc_ns=env.receive_time_utc_ns,
                    receive_monotonic_ns=env.receive_monotonic_ns,
                    quality_flags=env.capture_flags,
                    source="recorder",
                )
                if ev is None:
                    continue
                ev_list = ev if isinstance(ev, list) else [ev]
                for item in ev_list:
                    if isinstance(item, DepthUpdateEvent):
                        continue
                    if getattr(item, "symbol", "").upper() != sym:
                        continue
                    _write_row(event_to_dict(item))

        # 2) L2 Orderbook Bridge Reconstruction (Doc 22 §1) — streaming & bounded memory!
        if want_l2:
            l2_chunks = _load_l2_bridge_chunks(
                rec_root,
                rev_manifest_path,
                mkt,
                sym,
                args.start_utc_ns,
                args.end_utc_ns,
            )
            l2_stats["bridge_chunks_loaded"] = len(l2_chunks)
            reconstructor = LocalOrderBookReconstructor(mkt, sym, top_k=20)
            rest_chunks = [c for c in l2_chunks if c.stream not in ("diff_depth", "depth_update")]
            diff_chunks = [c for c in l2_chunks if c.stream in ("diff_depth", "depth_update")]

            # Load lightweight REST depth snapshots first (only a few KB) sorted by receive_time_utc_ns
            snap_events: list[tuple[int, int, int | None, OrderBookSnapshotEvent | StreamHealthEvent]] = []
            seq_ord = 0
            for chunk in rest_chunks:
                chunks_decoded += 1
                for env in iter_raw_chunk_records(chunk, verify_hashes=True):
                    if args.end_utc_ns is not None and env.receive_time_utc_ns >= args.end_utc_ns:
                        continue
                    if env.symbol not in ("__GLOBAL__", "__MIXED__") and env.symbol.upper() != sym:
                        continue
                    parsed = parse_raw_record(
                        market=_parse_market(env.market),
                        symbol=env.symbol,
                        stream=env.stream,
                        raw_payload=env.raw_payload,
                        receive_time_utc_ns=env.receive_time_utc_ns,
                        receive_monotonic_ns=env.receive_monotonic_ns,
                        quality_flags=env.capture_flags,
                        source="recorder",
                    )
                    if parsed is None:
                        continue
                    items = parsed if isinstance(parsed, list) else [parsed]
                    for it in items:
                        if getattr(it, "symbol", "").upper() != sym:
                            continue
                        if isinstance(it, (OrderBookSnapshotEvent, StreamHealthEvent)):
                            snap_events.append((env.receive_time_utc_ns, seq_ord, env.connection_generation, it))
                            seq_ord += 1
            snap_events.sort(key=lambda tup: (tup[0], tup[1]))
            snap_idx = 0
            n_snaps = len(snap_events)

            def _drain_snaps_up_to(ts_ns: int) -> None:
                nonlocal snap_idx
                while snap_idx < n_snaps and snap_events[snap_idx][0] <= ts_ns:
                    _s_ts, _s_ord, s_gen, s_it = snap_events[snap_idx]
                    snap_idx += 1
                    if isinstance(s_it, OrderBookSnapshotEvent):
                        reconstructor.on_snapshot(s_it, conn_gen=s_gen)
                    elif isinstance(s_it, StreamHealthEvent):
                        reconstructor.on_health(s_it)

            # Stream diff_depth chunks chronologically, skipping frame sorting/serialization outside [start, end)!
            unavail_counts: dict[str, int] = {}
            diff_chunks.sort(key=lambda c: (c.receive_min_ns or c.created_at_utc_ns, c.chunk_id))
            for chunk in diff_chunks:
                chunks_decoded += 1
                for env in iter_raw_chunk_records(chunk, verify_hashes=True):
                    recv_ns = env.receive_time_utc_ns
                    if args.end_utc_ns is not None and recv_ns >= args.end_utc_ns:
                        continue
                    if env.symbol not in ("__GLOBAL__", "__MIXED__") and env.symbol.upper() != sym:
                        continue
                    _drain_snaps_up_to(recv_ns)
                    try:
                        payload = json.loads(env.raw_payload)
                    except Exception:
                        continue
                    if not isinstance(payload, dict):
                        continue
                    if "data" in payload and isinstance(payload["data"], dict):
                        payload = payload["data"]
                    p_sym = str(payload.get("s") or env.symbol).upper()
                    if p_sym != sym:
                        continue
                    in_win = (args.start_utc_ns is None or recv_ns >= args.start_utc_ns) and (
                        args.end_utc_ns is None or recv_ns < args.end_utc_ns
                    )
                    frame, reason = reconstructor.on_raw_diff(
                        payload=payload,
                        receive_time_utc_ns=recv_ns,
                        quality_flags=env.capture_flags,
                        chunk_id=chunk.chunk_id,
                        conn_gen=env.connection_generation,
                        emit_frame=in_win,
                    )
                    if in_win:
                        l2_stats["diffs_in_window"] += 1
                        if frame is not None:
                            l2_stats["frames_synchronized"] += 1
                            _write_row(frame)
                        else:
                            rk = reason or "UNSYNCHRONIZED"
                            unavail_counts[rk] = unavail_counts.get(rk, 0) + 1
            l2_stats["snapshots_seen"] = reconstructor.snapshots_seen
            l2_stats["bridges_completed"] = reconstructor.bridges_completed
            l2_stats["unavailable_by_reason"] = unavail_counts
    finally:
        _flush_current_batch()

    partial_cov = bool(
        coverage.get("missing_partition_indexes")
        or coverage.get("missing_in_window_chunks")
        or coverage.get("pending_in_window_chunks")
    )
    summary: dict[str, Any] = {
        "status": "OK",
        "revision_id": resolved_rev_id,
        "manifest_sha256": manifest_sha256,
        "market": mkt.value,
        "symbol": sym,
        "streams": raw_streams,
        "partial_coverage": partial_cov,
        "chunks_decoded": chunks_decoded,
        "total_rows": total_rows,
        "batch_files": batch_files,
        "l2_reconstruction": l2_stats,
        "coverage": coverage,
    }
    if args.stream_progress:
        summary["type"] = "done"
    print(json.dumps(summary, separators=(",", ":")), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
