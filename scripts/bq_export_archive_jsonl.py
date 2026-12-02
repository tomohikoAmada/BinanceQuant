#!/usr/bin/env python3
"""Bounded streaming exporter: decodes verified Recorder raw .zst chunks into JSONL batch files for Workbench indexing.

Never loads an entire multi-day window into RAM: streams chunk-by-chunk with SHA-256 verification and
flushes bounded JSONL batch files so Rust sqlite_index.rs can ingest incrementally and cancellably.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from bq_feed.events import Market, event_to_dict  # noqa: E402
from bq_feed.replay import parse_raw_record  # noqa: E402
from bq_nautilus.recorder import (  # noqa: E402
    iter_raw_chunk_records,
    load_mcp_export_chunks,
)


def _norm_market_enum(raw: str) -> Market:
    s = (raw or "").strip().lower()
    if s in ("usdm", "usd_m", "usd-m", "um_perpetual", "usd_m_perpetual", "um"):
        return Market.USDM
    if s in ("spot",):
        return Market.SPOT
    return Market(raw.strip().upper())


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
    args = ap.parse_args(argv)

    rec_root = args.data_root
    if (rec_root / "recorder" / "latest.json").is_file() and not (rec_root / "latest.json").is_file():
        rec_root = rec_root / "recorder"

    mkt = _norm_market_enum(args.market)
    sym = args.symbol.strip().upper()
    streams = [s.strip() for s in args.streams.split(",") if s.strip()] or None
    rev_manifest_path: Path | None = None
    if args.revision_id:
        cand = rec_root / "revisions" / str(args.revision_id).strip() / "manifest.json"
        if cand.is_file():
            rev_manifest_path = cand
    coverage: dict[str, Any] = {}
    refs = load_mcp_export_chunks(
        rec_root,
        revision_manifest_path=rev_manifest_path,
        market_filter={mkt},
        symbol_filter={sym},
        stream_filter=set(streams) if streams else None,
        min_utc_ns=args.start_utc_ns,
        max_utc_ns=args.end_utc_ns,
        allow_partial_cache=not args.require_complete,
        verify_index_sha=True,
        coverage_out=coverage,
    )

    args.out_dir.mkdir(parents=True, exist_ok=True)
    batch_files: list[str] = []
    batch_idx = 0
    rows_in_batch = 0
    total_rows = 0
    fh = None

    def _open_next_batch() -> Any:
        nonlocal batch_idx, rows_in_batch, fh
        if fh is not None:
            fh.close()
        batch_idx += 1
        rows_in_batch = 0
        p = args.out_dir / f"batch_{batch_idx:05d}.jsonl"
        batch_files.append(str(p))
        fh = p.open("w", encoding="utf-8")
        return fh

    try:
        for chunk in refs:
            for env in iter_raw_chunk_records(chunk, verify_hashes=True):
                if args.start_utc_ns is not None and env.receive_time_utc_ns < args.start_utc_ns:
                    continue
                if args.end_utc_ns is not None and env.receive_time_utc_ns >= args.end_utc_ns:
                    continue
                if env.symbol.upper() != sym:
                    continue
                ev = parse_raw_record(
                    market=env.market,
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
                    if fh is None or rows_in_batch >= args.batch_rows:
                        _open_next_batch()
                    fh.write(json.dumps(event_to_dict(item), separators=(",", ":")) + "\n")
                    rows_in_batch += 1
                    total_rows += 1
    finally:
        if fh is not None:
            fh.close()

    print(
        json.dumps(
            {
                "status": "OK",
                "chunks_decoded": len(refs),
                "total_rows": total_rows,
                "batch_files": batch_files,
                "coverage": coverage,
            },
            separators=(",", ":"),
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
