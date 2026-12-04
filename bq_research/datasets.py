"""Dataset discovery, quality inspection, and deterministic freezing for M-NT4.5."""

from __future__ import annotations

from dataclasses import asdict, replace
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import shutil
from typing import Any, Iterable
from uuid import uuid4

from bq_feed.events import (
    FeedEvent,
    Market,
    Stream,
    StreamHealthEvent,
    event_from_dict,
    event_to_dict,
)

from .clocks import resolve_event_clock, validate_clock_policy
from .store import ResearchWorkspaceStore, atomic_write_bytes, atomic_write_json, canonical_digest


class DatasetIntegrityError(ValueError):
    """Raised when a frozen dataset fails file byte SHA-256 or semantic content verification."""


def _resolve_source_path(store: ResearchWorkspaceStore, source_id: str | None) -> Path:
    if not source_id:
        base = store.data_root
    else:
        p = Path(source_id)
        if p.is_absolute():
            base = p
        elif (store.data_root / source_id).exists():
            base = (store.data_root / source_id).resolve()
        elif (store.workspace_root / source_id).exists():
            base = (store.workspace_root / source_id).resolve()
        else:
            base = (store.data_root / source_id).resolve()
    # Support BOTH Go download root (~/binance-mcp-data) and its recorder/ subdir transparently!
    if base.is_dir() and not (base / "latest.json").is_file() and not (base / "manifests").is_dir():
        rec_sub = base / "recorder"
        if (rec_sub / "latest.json").is_file():
            return rec_sub
    return base


def _detect_source_kind(path: Path) -> str:
    if not path.exists():
        return "missing"
    if path.is_file():
        if path.suffix == ".jsonl" or path.name.endswith(".json"):
            return "inline_events_file"
        return "unknown_file"
    if (path / "latest.json").is_file() and (path / "snapshots").is_dir():
        return "go_recorder_cache"
    if (path / "latest.json").is_file():
        return "mcp_export"
    if (path / "manifests").is_dir():
        return "raw_partition"
    if any(path.glob("*.jsonl")):
        return "jsonl_dir"
    if any(path.glob("*.csv")):
        return "vision_csv_dir"
    return "empty_or_unknown"


def _iter_inline_file_events(path: Path) -> list[FeedEvent]:
    raw_txt = path.read_text(encoding="utf-8").strip()
    if not raw_txt:
        return []
    if raw_txt.startswith("["):
        return [event_from_dict(d) for d in json.loads(raw_txt)]
    return [event_from_dict(json.loads(line)) for line in raw_txt.splitlines() if line.strip()]


def inspect_datasets(
    store: ResearchWorkspaceStore,
    *,
    source_id: str | None = None,
    market: str | None = None,
    symbols: list[str] | None = None,
    streams: list[str] | None = None,
    start_utc_ns: int | None = None,
    end_utc_ns: int | None = None,
    cursor: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    """Inspect local Recorder cache, mcp-export, cold partition, or Vision source with separate denominators."""
    src_path = _resolve_source_path(store, source_id)
    kind = _detect_source_kind(src_path)
    mkt_filter = {Market(market)} if market else None
    sym_filter = {str(s) for s in symbols} if symbols else None
    strm_filter = {str(s) for s in streams} if streams else None

    if kind == "missing":
        return {
            "status": "BLOCKED",
            "code": "SOURCE_NOT_FOUND",
            "source_path": str(src_path),
            "source_kind": kind,
            "reason": f"Dataset path does not exist: {src_path}",
            "next_action": "Provide valid BINANCE_MCP_DATA_DIR / recorder path or use Recorder manage_local_cache",
        }

    if kind in ("go_recorder_cache", "mcp_export"):
        from bq_nautilus.recorder import inspect_recorder_cache, load_mcp_export_chunks

        inv = inspect_recorder_cache(src_path, verify_manifest_sha=True)
        refs = load_mcp_export_chunks(
            src_path,
            market_filter=mkt_filter,
            symbol_filter=sym_filter,
            stream_filter=strm_filter,
            min_utc_ns=start_utc_ns,
            max_utc_ns=end_utc_ns,
            allow_partial_cache=True,
        )
        paged = refs[cursor : cursor + limit]
        has_more = (cursor + limit) < len(refs)
        next_cursor = (cursor + limit) if has_more else None
        prefetch_hint = None
        if inv["missing_chunk_count"] > 0:
            prefetch_hint = {
                "tool": "manage_local_cache",
                "action": "prefetch",
                "market": market,
                "symbols": symbols,
                "streams": streams,
                "start_utc_ns": str(start_utc_ns) if start_utc_ns is not None else None,
                "end_utc_ns": str(end_utc_ns) if end_utc_ns is not None else None,
                "include_baseline": True,
            }
        return {
            "status": "OK",
            "source_path": str(src_path),
            "source_kind": kind,
            "revision_id": inv["revision_id"],
            "manifest_sha256": inv["manifest_sha256"],
            "denominators": {
                "partitions_total": inv["partitions_total"],
                "indexed_ready_chunks": inv["ready_index_rows"],
                "locally_cached_raw": inv["locally_present_raw_rows"],
                "locally_cached_with_sidecar": inv["locally_present_raw_and_sidecar_rows"],
                "filtered_matched_chunks": len(refs),
                "missing_chunks_total": inv["missing_chunk_count"],
            },
            "capabilities": {
                "offline_replay": True,
                "live_bplus_supported": kind != "vision_csv_dir",
                "supports_l2": any(r.stream in ("diff_depth", "orderbook", "rest_observations") for r in refs),
            },
            "chunks_page": [
                {
                    "chunk_id": r.chunk_id,
                    "market": r.market,
                    "symbol": r.symbol,
                    "stream": r.stream,
                    "receive_min_ns": str(r.receive_min_ns) if r.receive_min_ns is not None else None,
                    "receive_max_ns": str(r.receive_max_ns) if r.receive_max_ns is not None else None,
                    "stored_sha256": r.stored_sha256,
                    "gap": r.gap,
                }
                for r in paged
            ],
            "next_cursor": next_cursor,
            "missing_chunks_sample": inv["missing_chunks_sample"][:10],
            "recommended_recorder_prefetch": prefetch_hint,
        }

    if kind == "raw_partition":
        from bq_nautilus.recorder import load_partition_chunks

        refs = load_partition_chunks(
            src_path,
            market_filter=mkt_filter,
            symbol_filter=sym_filter,
            stream_filter=strm_filter,
            min_utc_ns=start_utc_ns,
            max_utc_ns=end_utc_ns,
        )
        paged = refs[cursor : cursor + limit]
        return {
            "status": "OK",
            "source_path": str(src_path),
            "source_kind": kind,
            "denominators": {
                "filtered_matched_chunks": len(refs),
                "missing_chunks_total": 0,
            },
            "capabilities": {"offline_replay": True, "live_bplus_supported": True},
            "chunks_page": [
                {
                    "chunk_id": r.chunk_id,
                    "market": r.market,
                    "symbol": r.symbol,
                    "stream": r.stream,
                    "stored_sha256": r.stored_sha256,
                    "gap": r.gap,
                }
                for r in paged
            ],
            "next_cursor": (cursor + limit) if (cursor + limit) < len(refs) else None,
        }

    if kind == "inline_events_file":
        evs = _iter_inline_file_events(src_path)
        return {
            "status": "OK",
            "source_path": str(src_path),
            "source_kind": kind,
            "denominators": {"event_count": len(evs)},
            "capabilities": {"offline_replay": True, "live_bplus_supported": False},
        }

    return {
        "status": "BLOCKED",
        "code": "UNKNOWN_SOURCE_LAYOUT",
        "source_path": str(src_path),
        "source_kind": kind,
        "reason": f"Unrecognized dataset layout at {src_path}",
        "next_action": "Select a valid Recorder mcp-export/cache directory, raw partition, or JSONL events file",
    }


def verify_dataset_strict_eligibility(
    manifest: dict[str, Any],
    *,
    strict_clock: bool = True,
    allow_partial: bool = False,
) -> dict[str, Any] | None:
    """Shared Doc 22 §2/§3 gate for strict research consumers (features, training, validation, backtest).

    Blocks:
    1. Diagnostic-clock datasets (`clock_policy == 'exchange_event_diagnostic'`) from entering strict causal paths.
    2. Partial/incomplete datasets (`partial_coverage=True` or missing in-window partition indexes/chunks) from
       passing strict downstream gates unless caller explicitly opts into exploratory/partial mode.
    """
    clock_policy = str(manifest.get("clock_policy") or "recorder_receive_utc_ns")
    if strict_clock and clock_policy == "exchange_event_diagnostic":
        return {
            "status": "BLOCKED",
            "code": "CLOCK_POLICY_INCOMPATIBLE",
            "dataset_id": manifest.get("dataset_id"),
            "clock_policy": clock_policy,
            "revision_id": manifest.get("revision_id"),
            "reason": (
                "Dataset was frozen under 'exchange_event_diagnostic' clock policy and cannot enter strict "
                "first-visible feature export, strategy validation, or backtest."
            ),
            "next_action": (
                "Re-freeze from the same immutable revision_id with clock_policy='recorder_receive_utc_ns' "
                "for strict evaluation, or explicitly use exploratory mode for diagnostic inspection."
            ),
        }

    coverage = manifest.get("window_coverage") if isinstance(manifest.get("window_coverage"), dict) else (
        manifest.get("coverage") if isinstance(manifest.get("coverage"), dict) else {}
    )
    missing_part_idx = coverage.get("missing_partition_indexes") or []
    missing_in_win = coverage.get("missing_in_window_chunks") or []
    pending_in_win = coverage.get("pending_in_window_chunks") or []
    missing_chunks_count = int(manifest.get("missing_chunks") or 0)
    is_partial = bool(
        manifest.get("partial_coverage")
        or missing_chunks_count > 0
        or len(missing_part_idx) > 0
        or len(missing_in_win) > 0
        or len(pending_in_win) > 0
    )
    if is_partial and not allow_partial:
        return {
            "status": "BLOCKED",
            "code": "INSUFFICIENT_COVERAGE",
            "dataset_id": manifest.get("dataset_id"),
            "revision_id": manifest.get("revision_id"),
            "coverage_status": "PARTIAL",
            "partial_coverage": True,
            "missing_chunks": missing_chunks_count,
            "coverage": coverage,
            "reason": (
                "Dataset has partial/incomplete source coverage (missing partition indexes, chunks, or pending "
                "in-window artifacts) and cannot pass strict research gates."
            ),
            "next_action": (
                "Prefetch missing artifacts and re-freeze with require_complete=true, or explicitly pass "
                "exploratory/allow_partial policy for non-promotable exploration."
            ),
        }
    return None


def _event_matches(
    ev: FeedEvent,
    *,
    market: Market | None,
    symbols: set[str] | None,
    streams: set[str] | None,
    start_ns: int | None,
    end_ns: int | None,
    clock_policy: str = "recorder_receive_utc_ns",
    strict_clock: bool = True,
    counters: dict[str, int] | None = None,
    clock_quality_counts: dict[str, int] | None = None,
) -> bool:
    if market is not None and ev.market != market:
        return False
    if symbols is not None and ev.symbol not in symbols:
        return False
    if streams is not None and ev.stream.value not in streams:
        return False
    clk = resolve_event_clock(ev, clock_policy=clock_policy)
    if clk.visible_ns is None:
        if counters is not None:
            counters["excluded_unknown_clock"] = counters.get("excluded_unknown_clock", 0) + 1
        if strict_clock or start_ns is not None or end_ns is not None:
            return False
    else:
        if start_ns is not None and clk.visible_ns < start_ns:
            if counters is not None:
                counters["excluded_out_of_window"] = counters.get("excluded_out_of_window", 0) + 1
            return False
        if end_ns is not None and clk.visible_ns >= end_ns:
            if counters is not None:
                counters["excluded_out_of_window"] = counters.get("excluded_out_of_window", 0) + 1
            return False
    if clock_quality_counts is not None:
        clock_quality_counts[clk.clock_quality] = clock_quality_counts.get(clk.clock_quality, 0) + 1
    return True


def freeze_dataset(
    store: ResearchWorkspaceStore,
    *,
    source_id: str | None = None,
    events: list[dict[str, Any]] | None = None,
    vision_rows: list[dict[str, Any]] | None = None,
    revision_id: str | None = None,
    market: str = "SPOT",
    symbols: list[str] | None = None,
    streams: list[str] | None = None,
    start_utc_ns: int | None = None,
    end_utc_ns: int | None = None,
    warmup_ns: int = 0,
    clock_policy: str = "recorder_receive_utc_ns",
    dependency_policy: str = "strict_no_gap",
    require_complete: bool = False,
) -> dict[str, Any]:
    """Pin an immutable dataset version with SHA verification, clock domain, and quality intervals."""
    clock_policy = validate_clock_policy(clock_policy)
    mkt = Market(market)
    sym_set = {str(s) for s in symbols} if symbols else None
    strm_set = {str(s) for s in streams} if streams else None
    query_start = (start_utc_ns - warmup_ns) if (start_utc_ns is not None and warmup_ns > 0) else start_utc_ns

    chunk_meta: list[dict[str, Any]] = []
    frozen_events: list[FeedEvent] = []
    source_kind = "inline_events"
    resolved_revision = revision_id or "inline-v1"
    source_manifest_sha256: str | None = None
    missing_chunks = 0
    cache_missing_chunks_total = 0
    window_coverage: dict[str, Any] = {}
    strict_clock = not str(dependency_policy).startswith("exploratory")
    use_exchange_clock = clock_policy == "exchange_event_diagnostic"
    filter_counters: dict[str, int] = {"excluded_unknown_clock": 0, "excluded_out_of_window": 0}
    clock_quality_counts: dict[str, int] = {}

    if vision_rows is not None:
        from bq_feed.replay import parse_vision_agg_trade, parse_vision_book_ticker

        source_kind = "vision_archive"
        clock_policy = "vision_trade_proxy"
        seq = 0
        for row in vision_rows:
            seq += 1
            sym = row.get("symbol") or (next(iter(sym_set)) if sym_set else "BTCUSDT")
            if "best_bid_price" in row or "bestBidPrice" in row:
                ev: FeedEvent = replace(parse_vision_book_ticker(dict(row), market=mkt, symbol=sym), delivery_seq=seq)
            else:
                ev = replace(parse_vision_agg_trade(dict(row), market=mkt, symbol=sym), delivery_seq=seq)
            if _event_matches(
                ev,
                market=mkt,
                symbols=sym_set,
                streams=strm_set,
                start_ns=query_start,
                end_ns=end_utc_ns,
                clock_policy=clock_policy,
                strict_clock=strict_clock,
                counters=filter_counters,
                clock_quality_counts=clock_quality_counts,
            ):
                frozen_events.append(ev)
    elif events is not None:
        source_kind = "inline_events"
        for raw_ev in events:
            ev = event_from_dict(raw_ev)
            if _event_matches(
                ev,
                market=mkt,
                symbols=sym_set,
                streams=strm_set,
                start_ns=query_start,
                end_ns=end_utc_ns,
                clock_policy=clock_policy,
                strict_clock=strict_clock,
                counters=filter_counters,
                clock_quality_counts=clock_quality_counts,
            ):
                frozen_events.append(ev)
    else:
        src_path = _resolve_source_path(store, source_id)
        source_kind = _detect_source_kind(src_path)
        if source_kind == "missing" or source_kind == "empty_or_unknown":
            return {
                "status": "BLOCKED",
                "code": "SOURCE_UNAVAILABLE",
                "reason": f"Dataset source unavailable or unknown layout: {src_path}",
                "next_action": "Provide valid source_id, events, or vision_rows",
            }
        if source_kind in ("go_recorder_cache", "mcp_export"):
            from bq_nautilus.recorder import (
                RecorderArtifactError,
                RecorderCoverageError,
                inspect_recorder_cache,
                load_mcp_export_chunks,
            )

            rev_manifest_path: Path | None = None
            if revision_id:
                cand_rev = src_path / "revisions" / str(revision_id).strip() / "manifest.json"
                if cand_rev.is_file():
                    rev_manifest_path = cand_rev
                else:
                    # Check if latest.json matches requested revision_id; otherwise fail explicitly (no silent fallback!).
                    try:
                        latest_inv = inspect_recorder_cache(src_path, verify_manifest_sha=True)
                    except RecorderArtifactError as exc:
                        return {
                            "status": "BLOCKED",
                            "code": "MANIFEST_SHA_FAILED",
                            "reason": str(exc),
                            "next_action": "Re-fetch corrupted manifest via Recorder MCP",
                        }
                    if str(latest_inv.get("revision_id") or "") != str(revision_id).strip():
                        return {
                            "status": "BLOCKED",
                            "code": "REVISION_NOT_FOUND",
                            "requested_revision_id": str(revision_id),
                            "latest_revision_id": latest_inv.get("revision_id"),
                            "reason": f"Requested revision '{revision_id}' manifest not found locally under {src_path / 'revisions'}",
                            "next_action": "Re-preview to lock an available revision or restore the historical revision manifest locally",
                        }

            try:
                inv = inspect_recorder_cache(
                    src_path,
                    revision_manifest_path=rev_manifest_path,
                    verify_manifest_sha=True,
                )
            except RecorderArtifactError as exc:
                return {
                    "status": "BLOCKED",
                    "code": "MANIFEST_SHA_FAILED",
                    "reason": str(exc),
                    "next_action": "Re-fetch corrupted manifest via Recorder MCP",
                }
            if revision_id and inv["revision_id"] and str(revision_id).strip() != str(inv["revision_id"]):
                return {
                    "status": "BLOCKED",
                    "code": "REVISION_MISMATCH",
                    "reason": f"Requested revision {revision_id} != manifest revision {inv['revision_id']}",
                    "next_action": "Verify the revision manifest integrity or re-preview",
                }
            resolved_revision = str(inv["revision_id"] or resolved_revision)
            source_manifest_sha256 = str(inv.get("manifest_sha256") or "")
            try:
                refs = load_mcp_export_chunks(
                    src_path,
                    revision_manifest_path=rev_manifest_path,
                    market_filter={mkt},
                    symbol_filter=sym_set,
                    stream_filter=strm_set,
                    min_utc_ns=query_start,
                    max_utc_ns=end_utc_ns,
                    allow_partial_cache=not require_complete,
                    use_exchange_time=use_exchange_clock,
                    verify_index_sha=True,
                    coverage_out=window_coverage,
                )
            except RecorderCoverageError as exc:
                return {
                    "status": "BLOCKED",
                    "code": "INSUFFICIENT_COVERAGE",
                    "revision_id": resolved_revision,
                    "reason": str(exc),
                    "coverage": exc.coverage,
                    "next_action": "Sync/prefetch missing partition indexes and in-window raw chunks via manage_local_cache, or explicitly set require_complete=false for exploratory partial freeze",
                }
            except RecorderArtifactError as exc:
                return {
                    "status": "BLOCKED",
                    "code": "INDEX_INTEGRITY_FAILED",
                    "revision_id": resolved_revision,
                    "reason": str(exc),
                    "next_action": "Re-fetch corrupted partition index via Recorder MCP",
                }
            cache_missing_chunks_total = int(inv["missing_chunk_count"])
            missing_chunks = len(window_coverage.get("missing_in_window_chunks", [])) + len(
                window_coverage.get("missing_partition_indexes", [])
            )
        elif source_kind == "raw_partition":
            from bq_nautilus.recorder import load_partition_chunks

            refs = load_partition_chunks(
                src_path,
                market_filter={mkt},
                symbol_filter=sym_set,
                stream_filter=strm_set,
                min_utc_ns=query_start,
                max_utc_ns=end_utc_ns,
            )
            resolved_revision = src_path.name
        elif source_kind == "inline_events_file":
            refs = []
            for ev in _iter_inline_file_events(src_path):
                if _event_matches(
                    ev,
                    market=mkt,
                    symbols=sym_set,
                    streams=strm_set,
                    start_ns=query_start,
                    end_ns=end_utc_ns,
                    clock_policy=clock_policy,
                    strict_clock=strict_clock,
                    counters=filter_counters,
                    clock_quality_counts=clock_quality_counts,
                ):
                    frozen_events.append(ev)
        else:
            refs = []

        if source_kind in ("go_recorder_cache", "mcp_export", "raw_partition"):
            from bq_nautilus.recorder import RecorderArtifactError, read_recorder_events

            if not refs:
                return {
                    "status": "BLOCKED",
                    "code": "NO_MATCHING_CHUNKS",
                    "reason": "No locally available verified chunks match the requested window/filters",
                    "next_action": "Prefetch required partitions with manage_local_cache",
                }
            try:
                raw_loaded = read_recorder_events(
                    refs,
                    market_filter={mkt},
                    symbol_filter=sym_set,
                    stream_filter=strm_set,
                    min_utc_ns=query_start,
                    max_utc_ns=end_utc_ns,
                    verify_hashes=True,
                    filter_by_receive_time=not use_exchange_clock,
                )
            except RecorderArtifactError as exc:
                return {
                    "status": "BLOCKED",
                    "code": "CHUNK_INTEGRITY_FAILED",
                    "reason": str(exc),
                    "next_action": "Re-download corrupted chunk via Recorder MCP",
                }
            frozen_events = [
                ev
                for ev in raw_loaded
                if _event_matches(
                    ev,
                    market=mkt,
                    symbols=sym_set,
                    streams=strm_set,
                    start_ns=query_start,
                    end_ns=end_utc_ns,
                    clock_policy=clock_policy,
                    strict_clock=strict_clock,
                    counters=filter_counters,
                    clock_quality_counts=clock_quality_counts,
                )
            ]
            for r in refs:
                chunk_meta.append(
                    {
                        "chunk_id": r.chunk_id,
                        "market": r.market,
                        "symbol": r.symbol,
                        "stream": r.stream,
                        "stored_sha256": r.stored_sha256,
                        "uncompressed_sha256": r.uncompressed_sha256,
                        "stored_bytes": r.stored_bytes,
                        "gap": r.gap,
                    }
                )

    observed_streams = sorted({ev.stream.value for ev in frozen_events if not isinstance(ev, StreamHealthEvent)})
    observed_symbols = sorted({ev.symbol for ev in frozen_events})
    gap_intervals: list[dict[str, Any]] = []
    for ev in frozen_events:
        if isinstance(ev, StreamHealthEvent) and ev.status != "LIVE":
            gap_intervals.append(
                {
                    "symbol": ev.symbol,
                    "stream": ev.stream.value,
                    "status": ev.status,
                    "reason": ev.reason,
                    "observed_time_utc_ns": str(ev.observed_time_utc_ns),
                    "connection_generation": ev.connection_generation,
                }
            )

    encoded_rows = [event_to_dict(ev) for ev in frozen_events]
    events_semantic_sha256 = canonical_digest(encoded_rows)
    events_bytes = ("\n".join(json.dumps(r, sort_keys=True) for r in encoded_rows) + ("\n" if encoded_rows else "")).encode("utf-8")
    events_file_sha256 = hashlib.sha256(events_bytes).hexdigest()

    is_partial_cov = bool(
        window_coverage.get("missing_partition_indexes")
        or window_coverage.get("missing_in_window_chunks")
        or window_coverage.get("pending_in_window_chunks")
    )
    identity_payload = {
        "source_kind": source_kind,
        "revision_id": resolved_revision,
        "market": mkt.value,
        "symbols": sorted(sym_set) if sym_set else observed_symbols,
        "streams": sorted(strm_set) if strm_set else observed_streams,
        "start_utc_ns": start_utc_ns,
        "end_utc_ns": end_utc_ns,
        "warmup_ns": warmup_ns,
        "clock_policy": clock_policy,
        "dependency_policy": dependency_policy,
        "partial_coverage": is_partial_cov,
        "chunks": chunk_meta,
        "events_content_hash": events_semantic_sha256,
    }
    dataset_digest = canonical_digest(identity_payload)
    dataset_id = f"ds-{dataset_digest[:16]}"
    ds_dir = store.datasets_dir / dataset_id
    events_rel = f"datasets/{dataset_id}/events.jsonl"

    manifest = {
        "schema_version": "bq-dataset-manifest.v1",
        "integrity_schema": "dual_sha256_v2",
        "dataset_id": dataset_id,
        "dataset_digest": dataset_digest,
        "source_kind": source_kind,
        "revision_id": resolved_revision,
        "source_manifest_sha256": source_manifest_sha256,
        "market": mkt.value,
        "requested_symbols": sorted(sym_set) if sym_set else None,
        "requested_streams": sorted(strm_set) if strm_set else None,
        "observed_symbols": observed_symbols,
        "observed_streams": observed_streams,
        "start_utc_ns": str(start_utc_ns) if start_utc_ns is not None else None,
        "end_utc_ns": str(end_utc_ns) if end_utc_ns is not None else None,
        "warmup_ns": str(warmup_ns),
        "clock_policy": clock_policy,
        "dependency_policy": dependency_policy,
        "clock_quality_counts": dict(sorted(clock_quality_counts.items())),
        "excluded_unknown_clock_count": int(filter_counters["excluded_unknown_clock"]),
        "excluded_out_of_window_count": int(filter_counters["excluded_out_of_window"]),
        "chunk_count": len(chunk_meta),
        "missing_chunks": missing_chunks,
        "cache_missing_chunks_total": cache_missing_chunks_total,
        "partial_coverage": is_partial_cov,
        "coverage_status": "PARTIAL" if is_partial_cov else "COMPLETE",
        "window_coverage": window_coverage or None,
        "event_count": len(frozen_events),
        "gap_intervals": gap_intervals,
        "chunks": chunk_meta,
        "events_rel_path": events_rel,
        "events_bytes": len(events_bytes),
        "events_file_sha256": events_file_sha256,
        "events_semantic_sha256": events_semantic_sha256,
        "events_sha256": events_semantic_sha256,
    }

    if (ds_dir / "manifest.json").is_file() and (ds_dir / "events.jsonl").is_file():
        # Verify existing immutable dataset directory matches before reusing
        existing_manifest, _ = load_frozen_dataset(store, dataset_id, verify_integrity=True)
        if existing_manifest.get("events_semantic_sha256", existing_manifest.get("events_sha256")) != events_semantic_sha256:
            raise DatasetIntegrityError(f"Existing frozen dataset '{dataset_id}' content mismatch against new freeze")
        manifest_sha = hashlib.sha256((ds_dir / "manifest.json").read_bytes()).hexdigest()
    else:
        staging_dir = store.datasets_dir / f".staging_{dataset_id}_{uuid4().hex[:8]}"
        staging_dir.mkdir(parents=True, exist_ok=True)
        try:
            atomic_write_bytes(staging_dir / "events.jsonl", events_bytes)
            manifest_sha = atomic_write_json(staging_dir / "manifest.json", manifest)
            try:
                staging_dir.rename(ds_dir)
            except OSError:
                # Concurrent freeze of identical immutable dataset_id: verify published copy & discard staging
                if (ds_dir / "manifest.json").is_file():
                    load_frozen_dataset(store, dataset_id, verify_integrity=True)
                    shutil.rmtree(staging_dir, ignore_errors=True)
                    manifest_sha = hashlib.sha256((ds_dir / "manifest.json").read_bytes()).hexdigest()
                else:
                    raise
        except Exception:
            shutil.rmtree(staging_dir, ignore_errors=True)
            raise

    manifest["manifest_sha256"] = manifest_sha
    return {
        "status": "FROZEN",
        "dataset_id": dataset_id,
        "dataset_digest": dataset_digest,
        "manifest_sha256": manifest_sha,
        "events_file_sha256": events_file_sha256,
        "events_semantic_sha256": events_semantic_sha256,
        "source_kind": source_kind,
        "observed_symbols": observed_symbols,
        "observed_streams": observed_streams,
        "event_count": len(frozen_events),
        "chunk_count": len(chunk_meta),
        "missing_chunks": missing_chunks,
        "partial_coverage": manifest["partial_coverage"],
        "window_coverage": window_coverage or None,
        "gap_intervals_count": len(gap_intervals),
        "excluded_unknown_clock_count": int(filter_counters["excluded_unknown_clock"]),
        "excluded_out_of_window_count": int(filter_counters["excluded_out_of_window"]),
        "clock_policy": clock_policy,
        "dependency_policy": dependency_policy,
        "manifest_rel_path": f"datasets/{dataset_id}/manifest.json",
    }


def load_frozen_dataset(
    store: ResearchWorkspaceStore,
    dataset_id: str,
    *,
    verify_integrity: bool = True,
) -> tuple[dict[str, Any], list[FeedEvent]]:
    ds_dir = store.datasets_dir / dataset_id
    mpath = ds_dir / "manifest.json"
    if not mpath.is_file():
        raise FileNotFoundError(f"Unknown dataset_id '{dataset_id}' (missing {mpath})")
    manifest = json.loads(mpath.read_text(encoding="utf-8"))
    epath = ds_dir / "events.jsonl"
    if not epath.is_file():
        raise DatasetIntegrityError(f"Frozen dataset '{dataset_id}' missing events file: {epath}")
    raw_bytes = epath.read_bytes()
    actual_file_sha = hashlib.sha256(raw_bytes).hexdigest()
    raw_lines = [ln for ln in raw_bytes.decode("utf-8").splitlines() if ln.strip()]
    decoded = [json.loads(ln) for ln in raw_lines]
    actual_semantic_sha = canonical_digest(decoded)

    if verify_integrity:
        expected_file_sha = manifest.get("events_file_sha256")
        expected_semantic_sha = manifest.get("events_semantic_sha256") or manifest.get("events_sha256")
        expected_count = manifest.get("event_count")
        if expected_file_sha is None and expected_semantic_sha is None:
            raise DatasetIntegrityError(
                f"Frozen dataset '{dataset_id}' manifest has neither events_file_sha256 nor events_sha256; cannot verify"
            )
        if expected_file_sha is not None and actual_file_sha != str(expected_file_sha):
            raise DatasetIntegrityError(
                f"Frozen dataset '{dataset_id}' file byte SHA-256 mismatch: "
                f"expected={expected_file_sha}, actual={actual_file_sha}"
            )
        if expected_semantic_sha is not None and actual_semantic_sha != str(expected_semantic_sha):
            raise DatasetIntegrityError(
                f"Frozen dataset '{dataset_id}' semantic content SHA-256 mismatch: "
                f"expected={expected_semantic_sha}, actual={actual_semantic_sha}"
            )
        if expected_count is not None and len(decoded) != int(expected_count):
            raise DatasetIntegrityError(
                f"Frozen dataset '{dataset_id}' event_count mismatch: "
                f"expected={expected_count}, actual={len(decoded)}"
            )
        manifest["integrity_verification"] = {
            "status": "VERIFIED" if expected_file_sha is not None else "VERIFIED_LEGACY_SEMANTIC_ONLY",
            "file_sha256_checked": expected_file_sha is not None,
            "semantic_sha256_checked": expected_semantic_sha is not None,
            "actual_file_sha256": actual_file_sha,
            "actual_semantic_sha256": actual_semantic_sha,
        }

    events = [event_from_dict(d) for d in decoded]
    return manifest, events


__all__ = [
    "DatasetIntegrityError",
    "freeze_dataset",
    "inspect_datasets",
    "load_frozen_dataset",
]
