"""Dataset discovery, quality inspection, and deterministic freezing for M-NT4.5."""

from __future__ import annotations

from dataclasses import asdict, replace
from decimal import Decimal
import json
from pathlib import Path
from typing import Any, Iterable

from bq_feed.events import (
    FeedEvent,
    Market,
    Stream,
    StreamHealthEvent,
    event_from_dict,
    event_to_dict,
)

from .store import ResearchWorkspaceStore, atomic_write_json, canonical_digest


def _resolve_source_path(store: ResearchWorkspaceStore, source_id: str | None) -> Path:
    if not source_id:
        return store.data_root
    p = Path(source_id)
    if p.is_absolute():
        return p
    if (store.data_root / source_id).exists():
        return (store.data_root / source_id).resolve()
    if (store.workspace_root / source_id).exists():
        return (store.workspace_root / source_id).resolve()
    return (store.data_root / source_id).resolve()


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


def _event_matches(
    ev: FeedEvent,
    *,
    market: Market | None,
    symbols: set[str] | None,
    streams: set[str] | None,
    start_ns: int | None,
    end_ns: int | None,
) -> bool:
    if market is not None and ev.market != market:
        return False
    if symbols is not None and ev.symbol not in symbols:
        return False
    if streams is not None and ev.stream.value not in streams:
        return False
    ts = ev.observed_time_utc_ns if isinstance(ev, StreamHealthEvent) else getattr(ev, "receive_time_utc_ns", None)
    if ts is not None:
        if start_ns is not None and ts < start_ns:
            return False
        if end_ns is not None and ts >= end_ns:
            return False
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
    mkt = Market(market)
    sym_set = {str(s) for s in symbols} if symbols else None
    strm_set = {str(s) for s in streams} if streams else None
    query_start = (start_utc_ns - warmup_ns) if (start_utc_ns is not None and warmup_ns > 0) else start_utc_ns

    chunk_meta: list[dict[str, Any]] = []
    frozen_events: list[FeedEvent] = []
    source_kind = "inline_events"
    resolved_revision = revision_id or "inline-v1"
    missing_chunks = 0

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
            if _event_matches(ev, market=mkt, symbols=sym_set, streams=strm_set, start_ns=query_start, end_ns=end_utc_ns):
                frozen_events.append(ev)
    elif events is not None:
        source_kind = "inline_events"
        for raw_ev in events:
            ev = event_from_dict(raw_ev)
            if _event_matches(ev, market=mkt, symbols=sym_set, streams=strm_set, start_ns=query_start, end_ns=end_utc_ns):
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
            from bq_nautilus.recorder import RecorderArtifactError, inspect_recorder_cache, load_mcp_export_chunks

            try:
                inv = inspect_recorder_cache(src_path, verify_manifest_sha=True)
            except RecorderArtifactError as exc:
                return {
                    "status": "BLOCKED",
                    "code": "MANIFEST_SHA_FAILED",
                    "reason": str(exc),
                    "next_action": "Re-fetch corrupted manifest via Recorder MCP",
                }
            if revision_id and inv["revision_id"] and str(revision_id) != str(inv["revision_id"]):
                return {
                    "status": "BLOCKED",
                    "code": "REVISION_MISMATCH",
                    "reason": f"Requested revision {revision_id} != cache revision {inv['revision_id']}",
                    "next_action": "Pass matching revision_id or update cache revision",
                }
            resolved_revision = str(inv["revision_id"] or resolved_revision)
            refs = load_mcp_export_chunks(
                src_path,
                market_filter={mkt},
                symbol_filter=sym_set,
                stream_filter=strm_set,
                min_utc_ns=query_start,
                max_utc_ns=end_utc_ns,
                allow_partial_cache=not require_complete,
            )
            missing_chunks = int(inv["missing_chunk_count"])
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
                if _event_matches(ev, market=mkt, symbols=sym_set, streams=strm_set, start_ns=query_start, end_ns=end_utc_ns):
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
                frozen_events = read_recorder_events(
                    refs,
                    market_filter={mkt},
                    symbol_filter=sym_set,
                    stream_filter=strm_set,
                    min_utc_ns=query_start,
                    max_utc_ns=end_utc_ns,
                    verify_hashes=True,
                )
            except RecorderArtifactError as exc:
                return {
                    "status": "BLOCKED",
                    "code": "CHUNK_INTEGRITY_FAILED",
                    "reason": str(exc),
                    "next_action": "Re-download corrupted chunk via Recorder MCP",
                }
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
    events_content_hash = canonical_digest(encoded_rows)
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
        "chunks": chunk_meta,
        "events_content_hash": events_content_hash,
    }
    dataset_digest = canonical_digest(identity_payload)
    dataset_id = f"ds-{dataset_digest[:16]}"
    ds_dir = store.datasets_dir / dataset_id
    ds_dir.mkdir(parents=True, exist_ok=True)

    events_rel = f"datasets/{dataset_id}/events.jsonl"
    events_bytes = ("\n".join(json.dumps(r, sort_keys=True) for r in encoded_rows) + ("\n" if encoded_rows else "")).encode("utf-8")
    (ds_dir / "events.jsonl").write_bytes(events_bytes)

    manifest = {
        "schema_version": "bq-dataset-manifest.v1",
        "dataset_id": dataset_id,
        "dataset_digest": dataset_digest,
        "source_kind": source_kind,
        "revision_id": resolved_revision,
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
        "chunk_count": len(chunk_meta),
        "missing_chunks": missing_chunks,
        "event_count": len(frozen_events),
        "gap_intervals": gap_intervals,
        "chunks": chunk_meta,
        "events_rel_path": events_rel,
        "events_sha256": events_content_hash,
    }
    manifest_sha = atomic_write_json(ds_dir / "manifest.json", manifest)
    manifest["manifest_sha256"] = manifest_sha
    return {
        "status": "FROZEN",
        "dataset_id": dataset_id,
        "dataset_digest": dataset_digest,
        "manifest_sha256": manifest_sha,
        "source_kind": source_kind,
        "observed_symbols": observed_symbols,
        "observed_streams": observed_streams,
        "event_count": len(frozen_events),
        "gap_intervals_count": len(gap_intervals),
        "clock_policy": clock_policy,
        "dependency_policy": dependency_policy,
        "manifest_rel_path": f"datasets/{dataset_id}/manifest.json",
    }


def load_frozen_dataset(store: ResearchWorkspaceStore, dataset_id: str) -> tuple[dict[str, Any], list[FeedEvent]]:
    ds_dir = store.datasets_dir / dataset_id
    mpath = ds_dir / "manifest.json"
    if not mpath.is_file():
        raise FileNotFoundError(f"Unknown dataset_id '{dataset_id}' (missing {mpath})")
    manifest = json.loads(mpath.read_text(encoding="utf-8"))
    epath = ds_dir / "events.jsonl"
    raw_lines = [ln for ln in epath.read_text(encoding="utf-8").splitlines() if ln.strip()]
    decoded = [json.loads(ln) for ln in raw_lines]
    events = [event_from_dict(d) for d in decoded]
    return manifest, events


__all__ = [
    "freeze_dataset",
    "inspect_datasets",
    "load_frozen_dataset",
]
