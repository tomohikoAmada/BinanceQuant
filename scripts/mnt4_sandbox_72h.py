"""M-NT4 72h Frozen Sandbox Runner, Hourly Replay Auditor, Soak Verifier, and Bidirectional BMDR Cross-Checker."""

from __future__ import annotations

import argparse
import asyncio
from collections import defaultdict
from decimal import Decimal
import gzip
import json
from pathlib import Path
import sys
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from bq_feed.events import Market  # noqa: E402
from bq_feed.parity import compare_bidirectional_sequences  # noqa: E402
from bq_nautilus.mnt4_latency import recalculate_soak_latency  # noqa: E402
from bq_nautilus.recorder import load_mcp_export_chunks, read_recorder_events  # noqa: E402


def _default_btc_spot_instrument():
    from bq_nautilus.instruments import BmdInstrumentSpec

    spec = BmdInstrumentSpec(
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
    )
    return spec.to_nautilus_instrument()


def _norm_dec(v: Any) -> str:
    d = Decimal(str(v)).normalize()
    s = format(d, "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return "0" if s in {"", "-0"} else s


def _align_ordered_bbo_sequences(
    sandbox_rows: list[tuple[int, int, tuple[str, str, str, str]]],
    bmdr_rows: list[tuple[int, int, tuple[str, str, str, str]]],
    *,
    stream_label: str,
    window_start_ns: int,
    window_end_ns: int,
    boundary_buffer_ns: int = 2_000_000_000,
    max_clock_skew_ns: int = 2_000_000_000,
) -> dict[str, Any]:
    """Strict bidirectional ordered BBO parity that NEVER collapses A->B->A into a set.

    Each row is `(seq_idx, receive_ts_ns, (bid, bid_sz, ask, ask_sz))`.
    Matches occurrences of identical normalized BBO payloads in strictly increasing time order within
    `max_clock_skew_ns`, checks relative order preservation on matched pairs, separates boundary
    margin `[window_start, window_start + buf)` / `(window_end - buf, window_end]` from strict interior,
    and feeds paired/unpaired keys through `compare_bidirectional_sequences`.
    """
    interior_start = window_start_ns + boundary_buffer_ns
    interior_end = window_end_ns - boundary_buffer_ns
    if interior_end <= interior_start:
        # Very short synthetic fixture: treat entire range as interior with zero boundary margin
        interior_start = window_start_ns
        interior_end = window_end_ns + 1
        effective_buf = 0
    else:
        effective_buf = boundary_buffer_ns

    def _count_consecutive_dups(rows: list[tuple[int, int, tuple[str, str, str, str]]]) -> int:
        dups = 0
        for i in range(1, len(rows)):
            if rows[i][2] == rows[i - 1][2]:
                dups += 1
        return dups

    sb_by_payload: dict[tuple[str, str, str, str], list[tuple[int, int]]] = defaultdict(list)
    bm_by_payload: dict[tuple[str, str, str, str], list[tuple[int, int]]] = defaultdict(list)
    for seq, ts, payload in sandbox_rows:
        sb_by_payload[payload].append((seq, ts))
    for seq, ts, payload in bmdr_rows:
        bm_by_payload[payload].append((seq, ts))

    left_records: list[tuple[str, int | None, tuple[Any, ...]]] = []
    right_records: list[tuple[str, int | None, tuple[Any, ...]]] = []
    matched_seq_pairs: list[tuple[int, int]] = []
    clock_offsets_ms: list[float] = []
    match_counter = 0

    all_payloads = set(sb_by_payload.keys()) | set(bm_by_payload.keys())
    for payload in sorted(all_payloads):
        sb_list = sb_by_payload.get(payload, [])
        bm_list = bm_by_payload.get(payload, [])
        i = 0
        j = 0
        while i < len(sb_list) and j < len(bm_list):
            s_seq, s_ts = sb_list[i]
            b_seq, b_ts = bm_list[j]
            diff = s_ts - b_ts
            if abs(diff) <= max_clock_skew_ns:
                key = f"m:{match_counter}"
                match_counter += 1
                left_records.append((key, s_ts, payload))
                right_records.append((key, b_ts, payload))
                matched_seq_pairs.append((s_seq, b_seq))
                clock_offsets_ms.append(diff / 1_000_000.0)
                i += 1
                j += 1
            elif s_ts < b_ts:
                left_records.append((f"sb_only:{s_seq}", s_ts, payload))
                i += 1
            else:
                right_records.append((f"bm_only:{b_seq}", b_ts, payload))
                j += 1
        while i < len(sb_list):
            s_seq, s_ts = sb_list[i]
            left_records.append((f"sb_only:{s_seq}", s_ts, payload))
            i += 1
        while j < len(bm_list):
            b_seq, b_ts = bm_list[j]
            right_records.append((f"bm_only:{b_seq}", b_ts, payload))
            j += 1

    # Check relative order preservation among matched pairs
    matched_seq_pairs.sort(key=lambda pair: pair[0])
    order_inversions = 0
    max_b_seq = -1
    for _s_seq, b_seq in matched_seq_pairs:
        if b_seq < max_b_seq:
            order_inversions += 1
        else:
            max_b_seq = b_seq

    parity = compare_bidirectional_sequences(
        left_records,
        right_records,
        stream=stream_label,
        interior_start_ns=interior_start,
        interior_end_ns=interior_end,
        boundary_buffer_ns=effective_buf,
    )

    clock_offsets_ms.sort()
    clock_summary = {
        "samples": len(clock_offsets_ms),
        "min_ms": round(clock_offsets_ms[0], 3) if clock_offsets_ms else None,
        "p50_ms": round(clock_offsets_ms[len(clock_offsets_ms) // 2], 3) if clock_offsets_ms else None,
        "p95_ms": round(clock_offsets_ms[int(0.95 * (len(clock_offsets_ms) - 1))], 3) if clock_offsets_ms else None,
        "max_ms": round(clock_offsets_ms[-1], 3) if clock_offsets_ms else None,
    }

    missed_by_bmdr = int(parity["left_only_count"])
    missed_by_sandbox = int(parity["right_only_count"])
    matched_exact = len(matched_seq_pairs)

    if parity["status"] in {"NO_OBSERVATION", "INSUFFICIENT_EVIDENCE"}:
        status = "PENDING_BMDR_SEAL" if not bmdr_rows else "INSUFFICIENT"
    elif missed_by_sandbox == 0 and missed_by_bmdr == 0 and order_inversions == 0 and parity["status"] == "PASSED":
        status = "PASSED"
    else:
        status = "MISMATCH"

    return {
        "status": status,
        "matching_rule": "ordered_occurrence_bbo_with_skew_window_no_set_collapse",
        "boundary_buffer_ns": effective_buf,
        "max_clock_skew_ns": max_clock_skew_ns,
        "sandbox_raw_rows": len(sandbox_rows),
        "bmdr_raw_rows": len(bmdr_rows),
        "sandbox_interior_rows": int(parity["left_unique_keys"]),
        "bmdr_interior_rows": int(parity["right_unique_keys"]),
        "matched_exact_rows": matched_exact,
        "missed_by_sandbox": missed_by_sandbox,
        "missed_by_bmdr": missed_by_bmdr,
        "boundary_attributed_count": int(parity["boundary_attributed_count"]),
        "order_inversions": order_inversions,
        "sandbox_consecutive_duplicates": _count_consecutive_dups(sandbox_rows),
        "bmdr_consecutive_duplicates": _count_consecutive_dups(bmdr_rows),
        "clock_offset_sandbox_minus_bmdr": clock_summary,
        "parity_detail": parity,
    }


def cross_check_hour_against_bmdr(
    audit_path: Path,
    *,
    export_root: Path = Path("/srv/recorder-data/S-BMDR/mcp-export"),
    market: str = "SPOT",
    boundary_buffer_secs: float = 2.0,
    max_clock_skew_secs: float = 2.0,
) -> dict[str, Any]:
    """Strict bidirectional ordered BBO cross-check of a sealed sandbox hour against sealed S-BMDR archive."""
    audit_p = Path(audit_path)
    audit = json.loads(audit_p.read_text(encoding="utf-8"))
    events_path = Path(audit["hourly_events_path"])
    if not events_path.is_file() and (audit_p.parent / events_path.name).is_file():
        events_path = audit_p.parent / events_path.name

    meta = audit.get("metadata") or {}
    market_norm = market.upper()
    if market_norm == "SPOT":
        sym = str(meta.get("spot_symbol", "BTCUSDT"))
        target_iid = f"{sym}.BINANCE"
        bmdr_market = Market.SPOT
    elif market_norm in {"USDM", "USD_M", "USD_M_PERPETUAL"}:
        sym = str(meta.get("factor_usdm_symbol", "SOLUSDT"))
        target_iid = f"{sym}-PERP.BINANCE"
        bmdr_market = Market.USDM
    else:
        raise ValueError(f"Unsupported market: {market}")

    sandbox_rows: list[tuple[int, int, tuple[str, str, str, str]]] = []
    t_min: int | None = None
    t_max: int | None = None
    with gzip.open(events_path, "rt", encoding="utf-8") as fh:
        for seq_idx, ln in enumerate(fh):
            if not ln.strip():
                continue
            row = json.loads(ln)
            if row["instrument_id"] != target_iid:
                continue
            ts = int(row.get("wall_receive_ns") or row["ts_init"])
            payload = (
                _norm_dec(row["bid"]),
                _norm_dec(row["bid_sz"]),
                _norm_dec(row["ask"]),
                _norm_dec(row["ask_sz"]),
            )
            sandbox_rows.append((seq_idx, ts, payload))
            t_min = ts if t_min is None else min(t_min, ts)
            t_max = ts if t_max is None else max(t_max, ts)

    if t_min is None or t_max is None or not export_root.exists():
        return {
            "status": "PENDING_BMDR_ARCHIVE",
            "market": market_norm,
            "symbol": sym,
            "stream": "book_ticker",
            "sandbox_raw_rows": len(sandbox_rows),
        }

    buf_ns = int(boundary_buffer_secs * 1_000_000_000)
    skew_ns = int(max_clock_skew_secs * 1_000_000_000)
    query_pad_ns = max(5_000_000_000, buf_ns + skew_ns)

    refs = load_mcp_export_chunks(
        export_root,
        market_filter={bmdr_market},
        symbol_filter={sym},
        stream_filter={"book_ticker"},
        min_utc_ns=t_min - query_pad_ns,
        max_utc_ns=t_max + query_pad_ns,
    )
    bmdr_rows: list[tuple[int, int, tuple[str, str, str, str]]] = []
    for idx, ev in enumerate(read_recorder_events(refs, verify_hashes=True)):
        rx = getattr(ev, "receive_time_utc_ns", None)
        if rx is None:
            continue
        rx_i = int(rx)
        if (t_min - skew_ns) <= rx_i <= (t_max + skew_ns):
            payload = (
                _norm_dec(ev.best_bid_price),
                _norm_dec(ev.best_bid_quantity),
                _norm_dec(ev.best_ask_price),
                _norm_dec(ev.best_ask_quantity),
            )
            bmdr_rows.append((idx, rx_i, payload))

    if not bmdr_rows:
        return {
            "status": "PENDING_BMDR_SEAL",
            "market": market_norm,
            "symbol": sym,
            "stream": "book_ticker",
            "sandbox_raw_rows": len(sandbox_rows),
            "bmdr_raw_rows": 0,
            "chunks_checked": len(refs),
        }

    res = _align_ordered_bbo_sequences(
        sandbox_rows,
        bmdr_rows,
        stream_label=f"{market_norm}:{sym}:book_ticker",
        window_start_ns=t_min,
        window_end_ns=t_max,
        boundary_buffer_ns=buf_ns,
        max_clock_skew_ns=skew_ns,
    )
    res.update(
        {
            "hour_utc": audit.get("hour_utc"),
            "market": market_norm,
            "symbol": sym,
            "stream": "book_ticker",
            "chunks_checked": len(refs),
            "window_start_utc_ns": t_min,
            "window_end_utc_ns": t_max,
        }
    )
    return res


def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_run = sub.add_parser("run", help="Run zero-credential Nautilus Sandbox session (e.g. 259200s for 72h)")
    p_run.add_argument("--state-dir", type=Path, required=True)
    p_run.add_argument("--duration-secs", type=float, default=259200.0)
    p_run.add_argument("--spot-symbol", type=str, default="BTCUSDT")
    p_run.add_argument("--factor-usdm-symbol", type=str, default="SOLUSDT")
    p_run.add_argument("--trade-every-n-quotes", type=int, default=200)
    p_run.add_argument("--run-id", type=str, default=None)
    p_run.add_argument("--heartbeat-interval-secs", type=float, default=60.0)
    p_run.add_argument("--out", type=Path, default=None)

    p_rep = sub.add_parser("replay-hour", help="Replay a sealed .hour-audit.json deterministically")
    p_rep.add_argument("--audit", type=Path, required=True)
    p_rep.add_argument("--work-dir", type=Path, required=True)
    p_rep.add_argument("--trade-every-n-quotes", type=int, default=None)

    p_run_rep = sub.add_parser("replay-run", help="Replay all .hour-audit.json in a run continuously and via checkpoints")
    p_run_rep.add_argument("--state-dir", type=Path, required=True)
    p_run_rep.add_argument("--work-dir", type=Path, required=True)
    p_run_rep.add_argument("--trade-every-n-quotes", type=int, default=None)
    p_run_rep.add_argument("--allow-incomplete", action="store_true", default=False)

    p_verify = sub.add_parser(
        "verify-soak",
        help="Strict soak verifier requiring pre-locked run_manifest.json, run_final_summary.json & full chain pass",
    )
    p_verify.add_argument("--state-dir", type=Path, required=True)
    p_verify.add_argument("--work-dir", type=Path, required=True)
    p_verify.add_argument("--min-duration-secs", type=float, default=None)
    p_verify.add_argument("--expected-run-id", type=str, default=None)
    p_verify.add_argument("--trade-every-n-quotes", type=int, default=None)
    p_verify.add_argument("--chained-workers", type=int, default=1)
    p_verify.add_argument("--out", type=Path, default=None)

    p_lat = sub.add_parser(
        "recalculate-latency",
        help="Exact full-event offline latency recalculation per hour, instrument, and full run (Doc 22 §6)",
    )
    p_lat.add_argument("--state-dir", type=Path, required=True)
    p_lat.add_argument("--workers", type=int, default=1)
    p_lat.add_argument("--out", type=Path, default=None)

    p_chk = sub.add_parser("cross-check-bmdr", help="Bidirectional ordered BBO cross-check against S-BMDR archive")
    p_chk.add_argument("--audit", type=Path, required=True)
    p_chk.add_argument("--export-root", type=Path, default=Path("/srv/recorder-data/S-BMDR/mcp-export"))
    p_chk.add_argument("--market", type=str, default="SPOT", choices=["SPOT", "USDM", "BOTH"])
    p_chk.add_argument("--boundary-buffer-secs", type=float, default=2.0)
    p_chk.add_argument("--max-clock-skew-secs", type=float, default=2.0)

    args = parser.parse_args()
    if args.cmd == "run":
        from bq_nautilus.mnt4_sandbox import run_sandbox_session

        res = asyncio.run(
            run_sandbox_session(
                state_dir=args.state_dir,
                duration_secs=float(args.duration_secs),
                spot_symbol=args.spot_symbol,
                factor_usdm_symbol=args.factor_usdm_symbol,
                trade_every_n_quotes=int(args.trade_every_n_quotes),
                repo_root=REPO_ROOT,
                run_id=args.run_id,
                heartbeat_interval_secs=float(args.heartbeat_interval_secs),
            )
        )
        txt = json.dumps(res, indent=2)
        if args.out:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(txt + "\n", encoding="utf-8")
        print(txt)
        if res.get("status") != "PASSED":
            raise SystemExit(1)
    elif args.cmd == "replay-hour":
        from bq_nautilus.mnt4_sandbox import replay_sealed_hour

        res = replay_sealed_hour(
            args.audit,
            spot_instrument=_default_btc_spot_instrument(),
            work_dir=args.work_dir,
            trade_every_n_quotes=args.trade_every_n_quotes,
        )
        print(json.dumps(res, indent=2))
        if (
            res.get("status") != "PASSED"
            or not res.get("intents_exact_match")
            or not res.get("equity_exact_match")
            or not res.get("position_exact_match")
            or not res.get("rejections_exact_match")
        ):
            raise SystemExit(1)
    elif args.cmd == "replay-run":
        from bq_nautilus.mnt4_sandbox import replay_sealed_run

        audits = sorted(Path(args.state_dir).glob("audit_*.hour-audit.json"))
        res = replay_sealed_run(
            audits,
            spot_instrument=_default_btc_spot_instrument(),
            work_dir=args.work_dir,
            trade_every_n_quotes=args.trade_every_n_quotes,
            require_complete_run=not args.allow_incomplete,
        )
        print(json.dumps(res, indent=2))
        if res.get("status") != "PASSED" or not res.get("continuous_vs_chained_exact_match"):
            raise SystemExit(1)
    elif args.cmd == "verify-soak":
        from bq_nautilus.mnt4_sandbox import verify_soak_run

        res = verify_soak_run(
            args.state_dir,
            spot_instrument=_default_btc_spot_instrument(),
            work_dir=args.work_dir,
            min_duration_secs=args.min_duration_secs,
            expected_run_id=args.expected_run_id,
            trade_every_n_quotes=args.trade_every_n_quotes,
            chained_workers=int(args.chained_workers),
        )
        txt = json.dumps(res, indent=2)
        if args.out:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(txt + "\n", encoding="utf-8")
        print(txt)
        if res.get("status") != "PASSED":
            raise SystemExit(1)
    elif args.cmd == "recalculate-latency":
        res = recalculate_soak_latency(
            args.state_dir,
            workers=int(args.workers),
        )
        txt = json.dumps(res, indent=2)
        if args.out:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(txt + "\n", encoding="utf-8")
        print(txt)
        if res.get("status") != "PASSED":
            raise SystemExit(1)
    else:
        if args.market == "BOTH":
            spot_res = cross_check_hour_against_bmdr(
                args.audit,
                export_root=args.export_root,
                market="SPOT",
                boundary_buffer_secs=args.boundary_buffer_secs,
                max_clock_skew_secs=args.max_clock_skew_secs,
            )
            usdm_res = cross_check_hour_against_bmdr(
                args.audit,
                export_root=args.export_root,
                market="USDM",
                boundary_buffer_secs=args.boundary_buffer_secs,
                max_clock_skew_secs=args.max_clock_skew_secs,
            )
            out = {"SPOT": spot_res, "USDM": usdm_res}
            print(json.dumps(out, indent=2))
        else:
            res = cross_check_hour_against_bmdr(
                args.audit,
                export_root=args.export_root,
                market=args.market,
                boundary_buffer_secs=args.boundary_buffer_secs,
                max_clock_skew_secs=args.max_clock_skew_secs,
            )
            print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
