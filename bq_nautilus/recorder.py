"""Verified Python 3.13 Recorder raw/mcp-export reader and Nautilus data converters."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
import sqlite3
import struct
from typing import Any, Iterable, Iterator
from uuid import UUID

import cbor2
import google_crc32c
import zstandard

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
try:
    from .custom_data import (
        BMD_LIQUIDATION_DATATYPE,
        BMD_REFERENCE_DATATYPE,
        BMD_STREAM_QUALITY_DATATYPE,
        BmdLiquidationData,
        BmdReferenceData,
        BmdStreamQualityData,
        wrap_custom_data,
    )
except ModuleNotFoundError:  # pragma: no cover - pure-Python environments without nautilus_trader
    BMD_LIQUIDATION_DATATYPE = None  # type: ignore[assignment]
    BMD_REFERENCE_DATATYPE = None  # type: ignore[assignment]
    BMD_STREAM_QUALITY_DATATYPE = None  # type: ignore[assignment]
    BmdLiquidationData = None  # type: ignore[assignment,misc]
    BmdReferenceData = None  # type: ignore[assignment,misc]
    BmdStreamQualityData = None  # type: ignore[assignment,misc]
    wrap_custom_data = None  # type: ignore[assignment]
from bq_feed.replay import (
    _MARKET_ALIASES,
    _MARKET_TO_RECORDER_CANDIDATES,
    _normalize_manifest_stream,
    _parse_market,
    parse_raw_record,
)

RAW_MAGIC = b"BMRCHNK\x1a"
FORMAT_MAJOR = 1
FORMAT_MINOR = 0
BYTE_ORDER_MARKER = 0xFEFF
MAX_HEADER_BODY_BYTES = 64 * 1024
FIXED_HEADER = struct.Struct(">8sBBHIII")
FRAME_PREFIX_WITHOUT_CRC = struct.Struct(">IHH")
FRAME_PREFIX = struct.Struct(">IHHI")


class RecorderArtifactError(RuntimeError):
    """Raised when a sealed Raw chunk or manifest fails verification."""


class RecorderCoverageError(RecorderArtifactError):
    """Raised when strict coverage cannot be proven (missing partition index, missing raw chunk, or pending in-window chunk)."""

    def __init__(self, message: str, *, coverage: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.coverage: dict[str, Any] = coverage or {}


@dataclass(frozen=True, slots=True)
class VerifiedChunkRef:
    chunk_id: str
    artifact_path: Path
    market: str
    symbol: str
    stream: str
    stored_bytes: int
    stored_sha256: str
    uncompressed_sha256: str
    created_at_utc_ns: int
    receive_min_ns: int | None
    receive_max_ns: int | None
    complete: bool
    gap: bool


@dataclass(frozen=True, slots=True)
class RawEnvelopeRecord:
    chunk_id: str
    ordinal: int
    market: str
    symbol: str
    stream: str
    receive_time_utc_ns: int
    receive_monotonic_ns: int
    capture_flags: tuple[str, ...]
    raw_payload: bytes
    connection_id: str | None = None
    snapshot_epoch: int | None = None
    connection_generation: int | None = None


def _is_bad_quality_flag(flag: str) -> bool:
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
    }:
        return True
    return any(tok in low for tok in ("drop", "gap", "malformed", "overflow"))


@dataclass(frozen=True, slots=True)
class NautilusConversionSummary:
    data: list[Any]
    quote_provenance: list[dict[str, Any]]
    proxy_ts_event_count: int
    health_events_count: int


def _read_up_to(source: Any, length: int) -> bytes:
    parts: list[bytes] = []
    remaining = length
    while remaining > 0:
        block = source.read(remaining)
        if not block:
            break
        parts.append(block)
        remaining -= len(block)
    return b"".join(parts)


def _decode_one_cbor(body: bytes) -> dict[str, Any]:
    src = io.BytesIO(body)
    val = cbor2.CBORDecoder(src).decode()
    if src.read(1):
        raise RecorderArtifactError("CBOR payload contains trailing bytes")
    if not isinstance(val, dict):
        raise RecorderArtifactError("CBOR root is not a map")
    return val


def verify_sealed_zstd_artifact(chunk: VerifiedChunkRef) -> None:
    """Verify exact compressed size, compressed SHA-256, and uncompressed SHA-256."""
    if not chunk.artifact_path.is_file():
        raise RecorderArtifactError(f"Missing sealed artifact: {chunk.artifact_path}")
    actual_size = chunk.artifact_path.stat().st_size
    if actual_size != chunk.stored_bytes:
        raise RecorderArtifactError(
            f"Size mismatch for {chunk.chunk_id}: expected {chunk.stored_bytes}, got {actual_size}"
        )
    comp_hash = hashlib.sha256()
    uncomp_hash = hashlib.sha256()
    dctx = zstandard.ZstdDecompressor()
    decomp = dctx.decompressobj()
    with chunk.artifact_path.open("rb") as fh:
        while block := fh.read(1024 * 1024):
            comp_hash.update(block)
            uncomp_hash.update(decomp.decompress(block))
        uncomp_hash.update(decomp.flush())
    if comp_hash.hexdigest() != chunk.stored_sha256:
        raise RecorderArtifactError(f"stored_sha256 mismatch for {chunk.chunk_id}")
    if uncomp_hash.hexdigest() != chunk.uncompressed_sha256:
        raise RecorderArtifactError(f"uncompressed_sha256 mismatch for {chunk.chunk_id}")


def iter_raw_chunk_records(
    chunk: VerifiedChunkRef,
    *,
    verify_hashes: bool = True,
) -> Iterator[RawEnvelopeRecord]:
    """Stream and verify one Raw chunk v1 zstd artifact frame by frame."""
    if verify_hashes:
        verify_sealed_zstd_artifact(chunk)

    dctx = zstandard.ZstdDecompressor()
    with chunk.artifact_path.open("rb") as compressed, dctx.stream_reader(compressed) as reader:
        fixed = _read_up_to(reader, FIXED_HEADER.size)
        if len(fixed) != FIXED_HEADER.size:
            raise RecorderArtifactError(f"Truncated fixed header in {chunk.chunk_id}")
        magic, major, minor, marker, flags, body_length, expected_crc = FIXED_HEADER.unpack(fixed)
        if magic != RAW_MAGIC or (major, minor) != (FORMAT_MAJOR, FORMAT_MINOR) or marker != BYTE_ORDER_MARKER:
            raise RecorderArtifactError(f"Invalid Raw chunk header in {chunk.chunk_id}")
        if flags != 0 or body_length > MAX_HEADER_BODY_BYTES:
            raise RecorderArtifactError(f"Unsupported Raw header flags/size in {chunk.chunk_id}")
        hdr_body = _read_up_to(reader, body_length)
        if len(hdr_body) != body_length:
            raise RecorderArtifactError(f"Truncated CBOR header in {chunk.chunk_id}")
        if google_crc32c.value(fixed[:-4] + hdr_body) != expected_crc:
            raise RecorderArtifactError(f"Header CRC32C mismatch in {chunk.chunk_id}")
        hdr = _decode_one_cbor(hdr_body)
        hdr_uuid = str(UUID(bytes=hdr["chunk_id"]))
        if hdr_uuid != chunk.chunk_id:
            raise RecorderArtifactError(f"Header chunk_id {hdr_uuid} != {chunk.chunk_id}")
        max_frame_bytes = int(hdr["max_frame_bytes"])

        ordinal = 0
        while True:
            prefix = _read_up_to(reader, FRAME_PREFIX.size)
            if not prefix:
                break
            if len(prefix) != FRAME_PREFIX.size:
                raise RecorderArtifactError(f"Truncated frame prefix in {chunk.chunk_id}")
            frame_len, f_flags, f_res, f_crc = FRAME_PREFIX.unpack(prefix)
            if frame_len > max_frame_bytes or f_flags != 0 or f_res != 0:
                raise RecorderArtifactError(f"Invalid frame prefix in {chunk.chunk_id}")
            body = _read_up_to(reader, frame_len)
            if len(body) != frame_len:
                raise RecorderArtifactError(f"Truncated frame body in {chunk.chunk_id}")
            if google_crc32c.value(prefix[: FRAME_PREFIX_WITHOUT_CRC.size] + body) != f_crc:
                raise RecorderArtifactError(f"Frame CRC32C mismatch in {chunk.chunk_id} at ordinal {ordinal}")
            env = _decode_one_cbor(body)
            raw_payload = env["raw_payload"]
            if not isinstance(raw_payload, bytes):
                raw_payload = bytes(raw_payload)
            yield RawEnvelopeRecord(
                chunk_id=chunk.chunk_id,
                ordinal=ordinal,
                market=str(env["market"]),
                symbol=str(env["symbol"]),
                stream=str(env["stream"]),
                receive_time_utc_ns=int(env["receive_time_utc_ns"]),
                receive_monotonic_ns=int(env["receive_monotonic_ns"]),
                capture_flags=tuple(str(f) for f in env.get("capture_flags", ())),
                raw_payload=raw_payload,
                connection_id=str(env["connection_id"]) if env.get("connection_id") is not None else None,
                snapshot_epoch=int(env["snapshot_epoch"]) if env.get("snapshot_epoch") is not None else None,
                connection_generation=(
                    int(env["connection_generation"])
                    if env.get("connection_generation") is not None
                    else (int(env["generation"]) if env.get("generation") is not None else None)
                ),
            )
            ordinal += 1


def _resolve_catalog_external_path(
    partition_root: Path,
    chunk_id: str,
    external_roots: dict[str, Path],
) -> Path | None:
    cat_path = partition_root / "catalog" / "catalog.sqlite"
    if not cat_path.is_file():
        return None
    con = sqlite3.connect(f"file:{cat_path}?mode=ro", uri=True)
    try:
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "archive_copies" in tables:
            rows = con.execute(
                "SELECT storage_id, target_relative_path FROM archive_copies WHERE chunk_id = ?",
                (chunk_id,),
            ).fetchall()
            for storage_id, rel in rows:
                root = external_roots.get(str(storage_id))
                if root is not None:
                    cand = (root / str(rel)).resolve()
                    if cand.is_file():
                        return cand
    finally:
        con.close()
    return None


def _matches_chunk_filters(
    *,
    c_market: str,
    c_symbol: str,
    c_stream: str,
    c_min: int | None,
    c_max: int | None,
    market_filter: set[Market] | None,
    symbol_filter: set[str] | None,
    norm_stream_filter: set[str] | None,
    min_utc_ns: int | None,
    max_utc_ns: int | None,
) -> bool:
    if market_filter and c_market not in {"__MIXED__", "__GLOBAL__"}:
        try:
            if _parse_market(c_market) not in market_filter:
                return False
        except ValueError:
            return False
    if symbol_filter and c_symbol not in {"__MIXED__", "__GLOBAL__"} and c_symbol not in symbol_filter:
        return False
    if norm_stream_filter and c_stream != "__MIXED__":
        norm_c = _normalize_manifest_stream(c_stream)
        matches = norm_c in norm_stream_filter or (
            norm_c == Stream.REFERENCE_DATA.value and Stream.ORDERBOOK.value in norm_stream_filter
        )
        if not matches:
            return False
    if min_utc_ns is not None and c_max is not None and int(c_max) < min_utc_ns:
        return False
    if max_utc_ns is not None and c_min is not None and int(c_min) >= max_utc_ns:
        return False
    return True


def load_partition_chunks(
    partition_root: Path,
    *,
    external_roots: dict[str, Path] | None = None,
    market_filter: set[Market] | None = None,
    symbol_filter: set[str] | None = None,
    stream_filter: set[str | Stream] | None = None,
    min_utc_ns: int | None = None,
    max_utc_ns: int | None = None,
) -> list[VerifiedChunkRef]:
    """Load and prune verified chunk refs from a Recorder partition directory."""
    manifests_dir = partition_root / "manifests"
    if not manifests_dir.is_dir():
        raise RecorderArtifactError(f"Missing manifests directory under {partition_root}")
    norm_stream_filter = (
        {_normalize_manifest_stream(s.value if isinstance(s, Stream) else str(s)) for s in stream_filter}
        if stream_filter is not None
        else None
    )
    ext = external_roots or {}
    refs: list[VerifiedChunkRef] = []
    for mpath in sorted(manifests_dir.glob("*.manifest.json")):
        doc = json.loads(mpath.read_text(encoding="utf-8"))
        if doc.get("manifest_schema_version") != "raw-chunk-manifest.v1":
            raise RecorderArtifactError(f"Unsupported manifest schema in {mpath.name}")
        c_market = str(doc["market"])
        c_symbol = str(doc["symbol"])
        c_stream = str(doc["stream"])
        tr = doc.get("receive_time_utc_range_ns") or {}
        c_min = int(tr["min"]) if tr.get("min") is not None else None
        c_max = int(tr["max"]) if tr.get("max") is not None else None
        if not _matches_chunk_filters(
            c_market=c_market,
            c_symbol=c_symbol,
            c_stream=c_stream,
            c_min=c_min,
            c_max=c_max,
            market_filter=market_filter,
            symbol_filter=symbol_filter,
            norm_stream_filter=norm_stream_filter,
            min_utc_ns=min_utc_ns,
            max_utc_ns=max_utc_ns,
        ):
            continue
        artifact = (partition_root / str(doc["relative_path"])).resolve()
        if not artifact.is_file():
            resolved = _resolve_catalog_external_path(partition_root, str(doc["chunk_id"]), ext)
            if resolved is None:
                raise RecorderArtifactError(f"Artifact unavailable for chunk {doc['chunk_id']}")
            artifact = resolved
        refs.append(
            VerifiedChunkRef(
                chunk_id=str(doc["chunk_id"]),
                artifact_path=artifact,
                market=c_market,
                symbol=c_symbol,
                stream=c_stream,
                stored_bytes=int(doc["stored_bytes"]),
                stored_sha256=str(doc["stored_sha256"]),
                uncompressed_sha256=str(doc["uncompressed_sha256"]),
                created_at_utc_ns=int(doc["created_at_utc_ns"]),
                receive_min_ns=c_min,
                receive_max_ns=c_max,
                complete=bool(doc.get("complete", False)),
                gap=bool(doc.get("gap", False)),
            )
        )
    refs.sort(key=lambda r: (r.created_at_utc_ns, r.chunk_id))
    return refs


def _partition_matches_market_filter(
    part_market: str | None,
    market_filter: set[Market] | None,
) -> bool:
    if not market_filter:
        return True
    if not part_market or part_market in {"__MIXED__", "mixed"}:
        return True
    try:
        return _parse_market(part_market) in market_filter
    except ValueError:
        return False


def _resolve_candidate_archive_roots(
    manifest: dict[str, Any],
    part_market: str,
    partition_id: str,
) -> list[Path]:
    markets_map = manifest.get("markets", {})
    candidate_keys: list[str] = [part_market]
    try:
        parsed_mkt = _parse_market(part_market)
        for cand in _MARKET_TO_RECORDER_CANDIDATES.get(parsed_mkt, ()):
            if cand not in candidate_keys:
                candidate_keys.append(cand)
    except ValueError:
        pass
    out: list[Path] = []
    seen: set[Path] = set()
    for key in candidate_keys:
        for raw_root in markets_map.get(key, {}).get("active_roots", []):
            p = Path(raw_root) / "partitions" / partition_id
            if p not in seen:
                seen.add(p)
                out.append(p)
    return out


def resolve_event_ts_ns(
    market: Market,
    *,
    stream: Stream,
    receive_time_utc_ns: int,
    exchange_event_time_ms: int | None = None,
    exchange_transaction_time_ms: int | None = None,
) -> tuple[int, str]:
    """Select canonical ts_event + provenance label aligned with native Rust clients."""
    if market == Market.USDM and stream in (Stream.BOOK_TICKER, Stream.DIFF_DEPTH):
        if exchange_transaction_time_ms is not None:
            return int(exchange_transaction_time_ms) * 1_000_000, "exchange_transaction_time_ms"
        if exchange_event_time_ms is not None:
            return int(exchange_event_time_ms) * 1_000_000, "exchange_event_time_ms_fallback"
        return receive_time_utc_ns, "capture_receive_proxy"
    if exchange_event_time_ms is not None:
        return int(exchange_event_time_ms) * 1_000_000, "exchange_event_time_ms"
    return receive_time_utc_ns, "capture_receive_proxy"


def _resolve_partition_artifact(
    export_root: Path,
    part: dict[str, Any],
    artifact_key: str,
    file_name: str,
) -> tuple[Path | None, str, str]:
    """Resolve a partition snapshot artifact across publisher layout and Go MCP local cache layout.
    Returns (path, layout, expected_sha256).
    """
    ref = (part.get("files") or {}).get(artifact_key) or {}
    expected_sha = str(ref.get("sha256") or "")
    url_path = str(ref.get("url_path") or "")
    if url_path:
        publisher_cand = export_root / url_path.removeprefix("export/")
        if publisher_cand.is_file():
            return publisher_cand, "publisher_export", expected_sha
    part_market = str(part.get("market", ""))
    part_id = str(part.get("partition_id", ""))
    if part_market and part_id and len(expected_sha) >= 16:
        go_cand = export_root / "snapshots" / part_market / part_id / expected_sha[:16] / file_name
        if go_cand.is_file():
            return go_cand, "go_local_cache", expected_sha
    return None, "missing", expected_sha


def _resolve_chunks_index_for_partition(
    export_root: Path,
    part: dict[str, Any],
) -> tuple[Path | None, str]:
    """Resolve chunks.jsonl across publisher mcp-export layout and Go MCP local download cache layout."""
    path, layout, _ = _resolve_partition_artifact(export_root, part, "chunks_jsonl", "chunks.jsonl")
    return path, layout


def _extract_chunk_exchange_range_ns(row: dict[str, Any]) -> tuple[int | None, int | None]:
    """Extract (min_ns, max_ns) from chunk exchange_time_ranges (handling ms vs ns units)."""
    ex_ranges = row.get("exchange_time_ranges")
    if not isinstance(ex_ranges, dict):
        return None, None
    lo: int | None = None
    hi: int | None = None
    for sub in ex_ranges.values():
        if not isinstance(sub, dict):
            continue
        r_min = sub.get("min")
        r_max = sub.get("max")
        if isinstance(r_min, int) and r_min > 0:
            v = r_min * 1_000_000 if r_min < 10**15 else r_min
            lo = v if lo is None else min(lo, v)
        if isinstance(r_max, int) and r_max > 0:
            v = r_max * 1_000_000 if r_max < 10**15 else r_max
            hi = v if hi is None else max(hi, v)
    return lo, hi


def _partition_time_envelope(
    export_root: Path,
    part: dict[str, Any],
    *,
    use_exchange_time: bool = False,
) -> tuple[int | None, int | None, bool]:
    """Return (min_ns, max_ns, complete_bounds) for a partition without fabricating unknown bounds."""
    if use_exchange_time:
        ex_rng = part.get("exchange_time_utc_range_ns")
        ex_comp = bool(part.get("exchange_time_range_complete", False))
        if isinstance(ex_rng, dict) and isinstance(ex_rng.get("min"), int) and isinstance(ex_rng.get("max"), int):
            e_min = ex_rng["min"] * 1_000_000 if ex_rng["min"] < 10**15 else ex_rng["min"]
            e_max = ex_rng["max"] * 1_000_000 if ex_rng["max"] < 10**15 else ex_rng["max"]
            return e_min, e_max, ex_comp
        return None, None, False

    rng = part.get("receive_time_utc_range_ns")
    if isinstance(rng, dict) and isinstance(rng.get("min"), int) and isinstance(rng.get("max"), int):
        comp_flag = part.get("receive_time_range_complete")
        if comp_flag is None:
            comp_flag = bool(part.get("is_cold", False)) and int((part.get("counts") or {}).get("pending") or 0) == 0
        return int(rng["min"]), int(rng["max"]), bool(comp_flag)

    # Fallback: read verified local partition.json if present.
    p_path, _, p_sha = _resolve_partition_artifact(export_root, part, "partition_json", "partition.json")
    if p_path is not None and p_path.is_file():
        raw = p_path.read_bytes()
        if not p_sha or hashlib.sha256(raw).hexdigest() == p_sha:
            try:
                pdoc = json.loads(raw.decode("utf-8"))
                pr = pdoc.get("receive_time_utc_range_ns")
                if isinstance(pr, dict) and isinstance(pr.get("min"), int) and isinstance(pr.get("max"), int):
                    is_closed = str(pdoc.get("state") or "") == "closed"
                    pending_zero = int((part.get("counts") or {}).get("pending") or 0) == 0
                    return int(pr["min"]), int(pr["max"]), bool(is_closed and pending_zero)
            except (UnicodeDecodeError, json.JSONDecodeError):
                pass
    return None, None, False


def _partition_provably_outside_window(
    p_min: int | None,
    p_max: int | None,
    bounds_complete: bool,
    *,
    min_utc_ns: int | None,
    max_utc_ns: int | None,
    use_exchange_time: bool = False,
) -> bool:
    """Return True ONLY when partition bounds strictly prove zero overlap with [min_utc_ns, max_utc_ns)."""
    if min_utc_ns is None and max_utc_ns is None:
        return False
    if use_exchange_time:
        if not bounds_complete or p_min is None or p_max is None:
            return False
        if max_utc_ns is not None and p_min >= max_utc_ns:
            return True
        if min_utc_ns is not None and p_max < min_utc_ns:
            return True
        return False
    # Receive time: lower bound p_min is monotonic even for open partitions!
    if max_utc_ns is not None and p_min is not None and p_min > 0 and p_min >= max_utc_ns:
        return True
    if bounds_complete and min_utc_ns is not None and p_max is not None and p_max > 0 and p_max < min_utc_ns:
        return True
    return False


def inspect_recorder_cache(
    export_root: Path,
    *,
    revision_manifest_path: Path | None = None,
    verify_manifest_sha: bool = True,
    verify_chunk_sha: bool = False,
) -> dict[str, Any]:
    """Inspect publisher mcp-export or portable Go MCP download cache with separate coverage denominators."""
    export_root = Path(export_root)
    latest_sha_ok: bool | None = None
    revision_id: str | None = None
    manifest_sha256: str | None = None
    if revision_manifest_path is None:
        latest_path = export_root / "latest.json"
        if not latest_path.is_file():
            raise RecorderArtifactError(f"Missing latest.json in {export_root}")
        latest = json.loads(latest_path.read_text(encoding="utf-8"))
        revision_id = str(latest.get("revision_id") or "")
        revision_manifest_path = export_root / str(latest["manifest_rel_path"])
        manifest_bytes = revision_manifest_path.read_bytes()
        manifest_sha256 = hashlib.sha256(manifest_bytes).hexdigest()
        expected_sha = latest.get("manifest_sha256")
        if expected_sha:
            latest_sha_ok = manifest_sha256 == str(expected_sha)
            if verify_manifest_sha and not latest_sha_ok:
                raise RecorderArtifactError(
                    f"Manifest sha256 mismatch for revision {revision_id}: {manifest_sha256} != {expected_sha}"
                )
        manifest = json.loads(manifest_bytes.decode("utf-8"))
    else:
        manifest_bytes = Path(revision_manifest_path).read_bytes()
        manifest_sha256 = hashlib.sha256(manifest_bytes).hexdigest()
        manifest = json.loads(manifest_bytes.decode("utf-8"))
        revision_id = str(manifest.get("revision_id") or "")

    archive_targets = {
        tid: Path(str(info["local_path"]))
        for tid, info in manifest.get("archive_targets", {}).items()
        if info.get("local_path")
    }
    partitions = manifest.get("partitions", [])
    go_indexes = 0
    pub_indexes = 0
    ready_rows = 0
    local_raw_rows = 0
    local_sidecar_rows = 0
    sha_verified_rows = 0
    missing_chunks: list[dict[str, Any]] = []

    for part in partitions:
        part_market = str(part.get("market", ""))
        part_id = str(part.get("partition_id", ""))
        chunks_jsonl, layout = _resolve_chunks_index_for_partition(export_root, part)
        if chunks_jsonl is None:
            continue
        if layout == "go_local_cache":
            go_indexes += 1
        elif layout == "publisher_export":
            pub_indexes += 1
        active_roots = _resolve_candidate_archive_roots(manifest, part_market, part_id)
        with chunks_jsonl.open("r", encoding="utf-8") as fh:
            for line in fh:
                if not line.strip():
                    continue
                row = json.loads(line)
                if not row.get("ready", False):
                    continue
                ready_rows += 1
                cid = str(row["chunk_id"])
                sid = row.get("storage_id")
                t_rel = row.get("target_relative_path")
                sidecar_rel = row.get("external_manifest_relative_path")
                raw_path: Path | None = None
                has_sidecar = False

                if layout == "go_local_cache" and sid and t_rel:
                    cand = export_root / "storage" / str(sid) / str(t_rel)
                    if cand.is_file():
                        raw_path = cand
                        if sidecar_rel and (export_root / "storage" / str(sid) / str(sidecar_rel)).is_file():
                            has_sidecar = True
                else:
                    if sid and t_rel and str(sid) in archive_targets:
                        cand = archive_targets[str(sid)] / str(t_rel)
                        if cand.is_file():
                            raw_path = cand
                            if sidecar_rel and (archive_targets[str(sid)] / str(sidecar_rel)).is_file():
                                has_sidecar = True
                    if raw_path is None:
                        for ar in active_roots:
                            mfile = ar / "manifests" / f"{cid}.manifest.json"
                            if mfile.is_file():
                                mdoc = json.loads(mfile.read_text(encoding="utf-8"))
                                cand = ar / str(mdoc["relative_path"])
                                if cand.is_file():
                                    raw_path = cand
                                    has_sidecar = True
                                    break
                if raw_path is None:
                    if len(missing_chunks) < 50:
                        missing_chunks.append(
                            {
                                "chunk_id": cid,
                                "market": str(row.get("market", "")),
                                "symbol": str(row.get("symbol", "")),
                                "stream": str(row.get("stream", "")),
                                "reason": "not_downloaded_locally" if layout == "go_local_cache" else "missing_on_publisher_host",
                                "receive_time_utc_range_ns": row.get("receive_time_utc_range_ns"),
                            }
                        )
                    continue
                local_raw_rows += 1
                if has_sidecar:
                    local_sidecar_rows += 1
                if verify_chunk_sha:
                    expected = str(row.get("stored_sha256") or "")
                    actual = hashlib.sha256(raw_path.read_bytes()).hexdigest()
                    if expected and actual == expected:
                        sha_verified_rows += 1

    return {
        "revision_id": revision_id,
        "manifest_sha256": manifest_sha256,
        "latest_digest_verified": latest_sha_ok,
        "partitions_total": len(partitions),
        "go_layout_indexes_present": go_indexes,
        "publisher_layout_indexes_present": pub_indexes,
        "ready_index_rows": ready_rows,
        "locally_present_raw_rows": local_raw_rows,
        "locally_present_raw_and_sidecar_rows": local_sidecar_rows,
        "sha_verified_rows": sha_verified_rows if verify_chunk_sha else None,
        "missing_chunk_count": ready_rows - local_raw_rows,
        "missing_chunks_sample": missing_chunks,
    }


def load_mcp_export_chunks(
    export_root: Path,
    *,
    revision_manifest_path: Path | None = None,
    market_filter: set[Market] | None = None,
    symbol_filter: set[str] | None = None,
    stream_filter: set[str | Stream] | None = None,
    min_utc_ns: int | None = None,
    max_utc_ns: int | None = None,
    allow_partial_cache: bool | None = None,
    use_exchange_time: bool = False,
    verify_index_sha: bool = True,
    coverage_out: dict[str, Any] | None = None,
) -> list[VerifiedChunkRef]:
    """Load and prune verified chunks across publisher mcp-export and portable Go MCP download caches.

    When allow_partial_cache=False (strict mode), any in-window (or unprovably out-of-window)
    partition missing chunks.jsonl, any chunks.jsonl failing SHA-256 verification, any pending
    in-window chunk, or any missing ready raw chunk raises RecorderCoverageError / RecorderArtifactError.
    """
    export_root = Path(export_root)
    revision_id = ""
    if revision_manifest_path is None:
        latest = json.loads((export_root / "latest.json").read_text(encoding="utf-8"))
        revision_id = str(latest.get("revision_id") or "")
        revision_manifest_path = export_root / str(latest["manifest_rel_path"])
        manifest_bytes = revision_manifest_path.read_bytes()
        expected_sha = latest.get("manifest_sha256")
        if expected_sha and hashlib.sha256(manifest_bytes).hexdigest() != str(expected_sha):
            raise RecorderArtifactError(
                f"Manifest sha256 mismatch in {revision_manifest_path}"
            )
        manifest = json.loads(manifest_bytes.decode("utf-8"))
    else:
        manifest = json.loads(Path(revision_manifest_path).read_text(encoding="utf-8"))
        revision_id = str(manifest.get("revision_id") or "")
    archive_targets = {
        tid: Path(str(info["local_path"]))
        for tid, info in manifest.get("archive_targets", {}).items()
        if info.get("local_path")
    }
    norm_stream_filter = (
        {_normalize_manifest_stream(s.value if isinstance(s, Stream) else str(s)) for s in stream_filter}
        if stream_filter is not None
        else None
    )
    coverage: dict[str, Any] = {
        "revision_id": revision_id,
        "expected_partitions": [],
        "pruned_out_of_window_partitions": [],
        "missing_partition_indexes": [],
        "unknown_bound_partitions": [],
        "missing_in_window_chunks": [],
        "pending_in_window_chunks": [],
        "verified_in_window_chunks": 0,
    }
    refs: list[VerifiedChunkRef] = []
    seen_chunks: set[str] = set()
    # In strict mode (allow_partial_cache=False), never skip missing partition indexes silently!
    strict_requested = allow_partial_cache is False

    for part in manifest.get("partitions", []):
        part_market = str(part.get("market", ""))
        part_id = str(part.get("partition_id", ""))
        if not _partition_matches_market_filter(part_market, market_filter):
            continue

        p_min, p_max, p_complete = _partition_time_envelope(
            export_root, part, use_exchange_time=use_exchange_time
        )
        if _partition_provably_outside_window(
            p_min,
            p_max,
            p_complete,
            min_utc_ns=min_utc_ns,
            max_utc_ns=max_utc_ns,
            use_exchange_time=use_exchange_time,
        ):
            coverage["pruned_out_of_window_partitions"].append(f"{part_market}/{part_id}")
            continue

        coverage["expected_partitions"].append(f"{part_market}/{part_id}")
        if not p_complete:
            coverage["unknown_bound_partitions"].append(f"{part_market}/{part_id}")

        chunks_jsonl, layout, expected_chunks_sha = _resolve_partition_artifact(
            export_root, part, "chunks_jsonl", "chunks.jsonl"
        )
        if chunks_jsonl is None or not chunks_jsonl.is_file():
            coverage["missing_partition_indexes"].append(
                {
                    "market": part_market,
                    "partition_id": part_id,
                    "expected_sha256": expected_chunks_sha,
                    "bounds_known": p_min is not None and p_max is not None,
                }
            )
            continue

        raw_chunks_bytes = chunks_jsonl.read_bytes()
        if verify_index_sha and expected_chunks_sha:
            actual_chunks_sha = hashlib.sha256(raw_chunks_bytes).hexdigest()
            if actual_chunks_sha != expected_chunks_sha:
                raise RecorderArtifactError(
                    f"chunks.jsonl sha256 mismatch for {part_market}/{part_id}: "
                    f"{actual_chunks_sha} != {expected_chunks_sha}"
                )

        partial_ok = (layout == "go_local_cache") if allow_partial_cache is None else bool(allow_partial_cache)
        active_roots = (
            _resolve_candidate_archive_roots(manifest, part_market, part_id)
            if layout != "go_local_cache"
            else []
        )
        for line in raw_chunks_bytes.decode("utf-8").splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            cid = str(row["chunk_id"])
            if cid in seen_chunks:
                continue
            tr = row.get("receive_time_utc_range_ns") or {}
            c_min = int(tr["min"]) if tr.get("min") is not None else None
            c_max = int(tr["max"]) if tr.get("max") is not None else None

            if use_exchange_time:
                ex_min, ex_max = _extract_chunk_exchange_range_ns(row)
                if ex_min is not None and ex_max is not None:
                    f_min, f_max = ex_min, ex_max
                else:
                    # Conservative cushion (60s) when exchange_time_ranges absent so late-received records are retained.
                    f_min = (c_min - 60_000_000_000) if c_min is not None else None
                    f_max = (c_max + 60_000_000_000) if c_max is not None else None
            else:
                f_min, f_max = c_min, c_max

            if not _matches_chunk_filters(
                c_market=str(row["market"]),
                c_symbol=str(row["symbol"]),
                c_stream=str(row["stream"]),
                c_min=f_min,
                c_max=f_max,
                market_filter=market_filter,
                symbol_filter=symbol_filter,
                norm_stream_filter=norm_stream_filter,
                min_utc_ns=min_utc_ns,
                max_utc_ns=max_utc_ns,
            ):
                continue

            if not row.get("ready", False):
                coverage["pending_in_window_chunks"].append(
                    {
                        "chunk_id": cid,
                        "partition_id": part_id,
                        "market": str(row.get("market", "")),
                        "symbol": str(row.get("symbol", "")),
                        "stream": str(row.get("stream", "")),
                        "pending_reason": row.get("pending_reason"),
                    }
                )
                continue

            artifact: Path | None = None
            sid = row.get("storage_id")
            t_rel = row.get("target_relative_path")
            if sid and t_rel:
                go_storage_cand = export_root / "storage" / str(sid) / str(t_rel)
                if go_storage_cand.is_file():
                    artifact = go_storage_cand
            if artifact is None and layout != "go_local_cache":
                if sid and t_rel and str(sid) in archive_targets:
                    cand = archive_targets[str(sid)] / str(t_rel)
                    if cand.is_file():
                        artifact = cand
                if artifact is None:
                    for ar in active_roots:
                        mfile = ar / "manifests" / f"{cid}.manifest.json"
                        if mfile.is_file():
                            mdoc = json.loads(mfile.read_text(encoding="utf-8"))
                            cand = ar / str(mdoc["relative_path"])
                            if cand.is_file():
                                artifact = cand
                                break
            if artifact is None:
                coverage["missing_in_window_chunks"].append(
                    {
                        "chunk_id": cid,
                        "partition_id": part_id,
                        "market": str(row.get("market", "")),
                        "symbol": str(row.get("symbol", "")),
                        "stream": str(row.get("stream", "")),
                    }
                )
                if partial_ok:
                    continue
                if coverage_out is not None:
                    coverage_out.update(coverage)
                raise RecorderCoverageError(
                    f"Sealed artifact for ready in-window chunk {cid} not found on archive or local cache",
                    coverage=coverage,
                )
            seen_chunks.add(cid)
            coverage["verified_in_window_chunks"] += 1
            refs.append(
                VerifiedChunkRef(
                    chunk_id=cid,
                    artifact_path=artifact,
                    market=str(row["market"]),
                    symbol=str(row["symbol"]),
                    stream=str(row["stream"]),
                    stored_bytes=int(row["stored_bytes"]),
                    stored_sha256=str(row["stored_sha256"]),
                    uncompressed_sha256=str(row["uncompressed_sha256"]),
                    created_at_utc_ns=int(row["created_at_utc_ns"]),
                    receive_min_ns=c_min,
                    receive_max_ns=c_max,
                    complete=not bool(row.get("gap", False)),
                    gap=bool(row.get("gap", False)),
                )
            )

    if coverage_out is not None:
        coverage_out.update(coverage)

    if strict_requested:
        missing_parts = coverage["missing_partition_indexes"]
        missing_chunks_list = coverage["missing_in_window_chunks"]
        pending_chunks_list = coverage["pending_in_window_chunks"]
        if missing_parts or missing_chunks_list or pending_chunks_list:
            raise RecorderCoverageError(
                f"Strict coverage failed for revision {revision_id}: "
                f"missing_partition_indexes={len(missing_parts)}, "
                f"missing_in_window_chunks={len(missing_chunks_list)}, "
                f"pending_in_window_chunks={len(pending_chunks_list)}",
                coverage=coverage,
            )

    refs.sort(key=lambda r: (r.created_at_utc_ns, r.chunk_id))
    return refs


def read_recorder_events(
    chunks: Iterable[VerifiedChunkRef],
    *,
    market_filter: set[Market] | None = None,
    symbol_filter: set[str] | None = None,
    stream_filter: set[str | Stream] | None = None,
    min_utc_ns: int | None = None,
    max_utc_ns: int | None = None,
    verify_hashes: bool = True,
    filter_by_receive_time: bool = True,
) -> list[FeedEvent]:
    """Decode, filter [min_utc_ns, max_utc_ns), and causally sort BMD FeedEvents."""
    norm_stream_filter = (
        {_normalize_manifest_stream(s.value if isinstance(s, Stream) else str(s)) for s in stream_filter}
        if stream_filter is not None
        else None
    )
    raw_items: list[tuple[int, int, int | None, FeedEvent]] = []
    ordinal = 0
    for chunk in chunks:
        for env in iter_raw_chunk_records(chunk, verify_hashes=verify_hashes):
            if filter_by_receive_time:
                if min_utc_ns is not None and env.receive_time_utc_ns < min_utc_ns:
                    continue
                if max_utc_ns is not None and env.receive_time_utc_ns >= max_utc_ns:
                    continue
            mkt = _parse_market(env.market)
            if market_filter and mkt not in market_filter:
                continue
            if symbol_filter and env.symbol not in {"__GLOBAL__", "__MIXED__"} and env.symbol not in symbol_filter:
                continue
            norm_env_stream = _normalize_manifest_stream(env.stream)
            if norm_stream_filter and not (
                norm_env_stream in norm_stream_filter
                or (norm_env_stream == Stream.REFERENCE_DATA.value and Stream.ORDERBOOK.value in norm_stream_filter)
            ):
                continue
            res = parse_raw_record(
                market=mkt,
                symbol=env.symbol,
                stream=env.stream,
                raw_payload=env.raw_payload,
                receive_time_utc_ns=env.receive_time_utc_ns,
                receive_monotonic_ns=env.receive_monotonic_ns,
                quality_flags=env.capture_flags,
                source="recorder_raw",
            )
            if res is None:
                continue
            items = res if isinstance(res, list) else [res]
            for item in items:
                if symbol_filter and getattr(item, "symbol", None) not in symbol_filter:
                    continue
                if norm_stream_filter and item.stream.value not in norm_stream_filter:
                    continue
                raw_items.append((env.receive_time_utc_ns, ordinal, env.connection_generation, item))
                ordinal += 1

    raw_items.sort(key=lambda tup: (tup[0], tup[1]))

    out: list[FeedEvent] = []
    seq = 0
    from dataclasses import replace

    for ts_ns, _, conn_gen, ev in raw_items:
        bad_flags = [f for f in getattr(ev, "quality_flags", ()) if _is_bad_quality_flag(f)]
        if bad_flags and not isinstance(ev, StreamHealthEvent):
            seq += 1
            out.append(
                StreamHealthEvent(
                    venue=ev.venue,
                    market=ev.market,
                    symbol=ev.symbol,
                    stream=ev.stream,
                    status="GAP",
                    reason=f"recorder_{bad_flags[0]}",
                    observed_time_utc_ns=ts_ns,
                    delivery_seq=seq,
                    connection_generation=conn_gen,
                    source=ev.source,
                )
            )
        seq += 1
        out.append(replace(ev, delivery_seq=seq))
    return out


def bmd_book_ticker_to_quote_tick(
    ev: BookTickerEvent,
    instrument: Any,
    *,
    delay_ns: int = 0,
) -> tuple[Any, dict[str, Any]]:
    """Convert BMD BookTickerEvent -> Nautilus QuoteTick + explicit clock/id provenance."""
    from nautilus_trader.model import Price, Quantity, QuoteTick

    if ev.receive_time_utc_ns is None or ev.receive_time_utc_ns <= 0:
        raise ValueError("BookTickerEvent missing receive_time_utc_ns")
    ts_event, ts_event_source = resolve_event_ts_ns(
        ev.market,
        stream=Stream.BOOK_TICKER,
        receive_time_utc_ns=ev.receive_time_utc_ns,
        exchange_event_time_ms=ev.exchange_event_time_ms,
        exchange_transaction_time_ms=ev.exchange_transaction_time_ms,
    )
    ts_init = ev.receive_time_utc_ns + delay_ns
    p_dp = instrument.price_precision
    s_dp = instrument.size_precision
    tick = QuoteTick(
        instrument_id=instrument.id,
        bid_price=Price.from_decimal_dp(Decimal(ev.best_bid_price), p_dp),
        ask_price=Price.from_decimal_dp(Decimal(ev.best_ask_price), p_dp),
        bid_size=Quantity.from_decimal_dp(Decimal(ev.best_bid_quantity), s_dp),
        ask_size=Quantity.from_decimal_dp(Decimal(ev.best_ask_quantity), s_dp),
        ts_event=ts_event,
        ts_init=ts_init,
    )
    prov = {
        "update_id": ev.update_id,
        "delivery_seq": ev.delivery_seq,
        "exchange_event_time_ms": ev.exchange_event_time_ms,
        "exchange_transaction_time_ms": ev.exchange_transaction_time_ms,
        "ts_event": ts_event,
        "ts_init": ts_init,
        "ts_event_source": ts_event_source,
        "quality_flags": list(ev.quality_flags),
        "bid_price": str(tick.bid_price),
        "ask_price": str(tick.ask_price),
        "bid_size": str(tick.bid_size),
        "ask_size": str(tick.ask_size),
    }
    return tick, prov


def bmd_agg_trade_to_trade_tick(
    ev: AggTradeEvent,
    instrument: Any,
    *,
    delay_ns: int = 0,
) -> Any:
    """Convert BMD AggTradeEvent -> Nautilus TradeTick."""
    from nautilus_trader.model import AggressorSide, Price, Quantity, TradeId, TradeTick

    if ev.receive_time_utc_ns is None or ev.receive_time_utc_ns <= 0:
        raise ValueError("AggTradeEvent missing receive_time_utc_ns")
    ts_event = ev.trade_time_ns if ev.trade_time_ns is not None else ev.trade_time_ms * 1_000_000
    ts_init = ev.receive_time_utc_ns + delay_ns
    aggressor = AggressorSide.SELL if ev.buyer_is_maker else AggressorSide.BUY
    return TradeTick(
        instrument_id=instrument.id,
        price=Price.from_decimal_dp(Decimal(ev.price), instrument.price_precision),
        size=Quantity.from_decimal_dp(Decimal(ev.quantity), instrument.size_precision),
        aggressor_side=aggressor,
        trade_id=TradeId(str(ev.aggregate_trade_id)),
        ts_event=ts_event,
        ts_init=ts_init,
    )


def bmd_health_to_stream_quality(
    ev: StreamHealthEvent,
    *,
    delay_ns: int = 0,
) -> Any:
    """Convert BMD StreamHealthEvent -> CustomData(BmdStreamQuality) without mutating InstrumentStatus."""
    ts_ev = ev.observed_time_utc_ns
    payload = BmdStreamQualityData(
        market=ev.market.value,
        symbol=ev.symbol,
        stream=ev.stream.value,
        status=ev.status,
        reason=ev.reason,
        observed_time_utc_ns=ts_ev,
        ts_event=ts_ev,
        ts_init=ts_ev + delay_ns,
        connection_generation=ev.connection_generation,
        delivery_seq=ev.delivery_seq,
    )
    return wrap_custom_data(BMD_STREAM_QUALITY_DATATYPE, payload)


def bmd_health_to_instrument_status(
    ev: StreamHealthEvent,
    instrument: Any,
    *,
    delay_ns: int = 0,
) -> Any:
    """Convert an explicit venue status event -> Nautilus InstrumentStatus."""
    from nautilus_trader.model import InstrumentStatus, MarketStatusAction

    healthy = ev.status == "LIVE"
    action = MarketStatusAction.TRADING if healthy else MarketStatusAction.HALT
    ts_ev = ev.observed_time_utc_ns
    return InstrumentStatus(
        instrument_id=instrument.id,
        action=action,
        ts_event=ts_ev,
        ts_init=ts_ev + delay_ns,
        reason=f"{ev.status}:{ev.reason}",
        is_trading=healthy,
        is_quoting=healthy,
    )


class AggTradeDeduplicator:
    """Per-(market, symbol) aggregate_trade_id deduplicator with bounded memory."""

    def __init__(self, max_seen_per_key: int = 100_000) -> None:
        self._max_seen = max_seen_per_key
        self._seen: dict[tuple[Market, str], set[int]] = {}
        self._order: dict[tuple[Market, str], list[int]] = {}
        self.duplicates_dropped = 0

    def check_and_add(self, market: Market, symbol: str, agg_trade_id: int) -> bool:
        """Return True if novel, False if duplicate."""
        key = (market, symbol)
        s = self._seen.setdefault(key, set())
        if agg_trade_id in s:
            self.duplicates_dropped += 1
            return False
        s.add(agg_trade_id)
        q = self._order.setdefault(key, [])
        q.append(agg_trade_id)
        if len(q) > self._max_seen:
            evict = q.pop(0)
            s.discard(evict)
        return True


class L2SequenceBridge:
    """Spot & USD-M L2 snapshot+diff_depth bridge with quality propagation, idempotency, and trusted snapshot bounds."""

    def __init__(self) -> None:
        self.synced = False
        self.bridged = False
        self.last_update_id: int | None = None
        self.gaps_detected = 0
        self.last_gap_reason: str | None = None
        self.trusted_bid_floor: Decimal | None = None
        self.trusted_ask_ceiling: Decimal | None = None
        self.isolated_deep_bids: dict[Decimal, Decimal] = {}
        self.isolated_deep_asks: dict[Decimal, Decimal] = {}
        self.isolated_provenance: list[str] = []
        self.incomplete_top_k: bool = False
        self._live_bids: dict[Decimal, Decimal] = {}
        self._live_asks: dict[Decimal, Decimal] = {}
        self._snapshot_bid_count: int = 0
        self._snapshot_ask_count: int = 0
        self._last_accepted_packet: tuple[int, int, int | None, str | None] | None = None

    @staticmethod
    def _packet_digest(
        bids: Iterable[tuple[Decimal, Decimal]] | None,
        asks: Iterable[tuple[Decimal, Decimal]] | None,
    ) -> str | None:
        if bids is None and asks is None:
            return None
        nb = tuple((str(Decimal(p)), str(Decimal(q))) for p, q in (bids or ()))
        na = tuple((str(Decimal(p)), str(Decimal(q))) for p, q in (asks or ()))
        return hashlib.sha256(json.dumps([nb, na], separators=(",", ":")).encode("utf-8")).hexdigest()[:16]

    def trusted_band_summary(self) -> dict[str, Any]:
        return {
            "synced": self.synced,
            "bridged": self.bridged,
            "last_update_id": self.last_update_id,
            "trusted_bid_floor": str(self.trusted_bid_floor) if self.trusted_bid_floor is not None else None,
            "trusted_ask_ceiling": str(self.trusted_ask_ceiling) if self.trusted_ask_ceiling is not None else None,
            "isolated_deep_bids": [[str(p), str(q)] for p, q in sorted(self.isolated_deep_bids.items(), reverse=True)],
            "isolated_deep_asks": [[str(p), str(q)] for p, q in sorted(self.isolated_deep_asks.items())],
            "isolated_provenance": list(self.isolated_provenance),
            "incomplete_top_k": self.incomplete_top_k,
            "gaps_detected": self.gaps_detected,
            "last_gap_reason": self.last_gap_reason,
        }

    def make_clear_deltas(self, instrument_id: Any, ts_event: int, ts_init: int) -> Any:
        from nautilus_trader.model import (
            BookAction,
            BookOrder,
            OrderBookDelta,
            OrderBookDeltas,
            OrderSide,
            Price,
            Quantity,
            RecordFlag,
        )

        clear = OrderBookDelta(
            instrument_id,
            BookAction.CLEAR,
            BookOrder(OrderSide.BUY, Price.from_str("0"), Quantity.from_str("0"), 0),
            RecordFlag.F_LAST.value,
            self.last_update_id or 0,
            ts_event,
            ts_init,
        )
        return OrderBookDeltas(instrument_id, [clear])

    def apply_snapshot(
        self,
        *,
        instrument: Any,
        bids: Iterable[tuple[Decimal, Decimal]],
        asks: Iterable[tuple[Decimal, Decimal]],
        last_update_id: int,
        ts_event: int,
        ts_init: int,
    ) -> Any:
        from nautilus_trader.model import (
            BookAction,
            BookOrder,
            OrderBookDelta,
            OrderBookDeltas,
            OrderSide,
            Price,
            Quantity,
            RecordFlag,
        )

        # Snapshot seeds baseline ID, but bridge is NOT synchronized until the first valid diff links it.
        self.synced = False
        self.bridged = False
        self.last_update_id = int(last_update_id)
        self.last_gap_reason = None
        self.isolated_deep_bids.clear()
        self.isolated_deep_asks.clear()
        self.isolated_provenance.clear()
        self.incomplete_top_k = False
        self._last_accepted_packet = None
        p_dp = instrument.price_precision
        s_dp = instrument.size_precision
        bid_map = {Decimal(p): Decimal(q) for p, q in bids if Decimal(q) > 0}
        ask_map = {Decimal(p): Decimal(q) for p, q in asks if Decimal(q) > 0}
        self._live_bids = dict(bid_map)
        self._live_asks = dict(ask_map)
        self._snapshot_bid_count = len(bid_map)
        self._snapshot_ask_count = len(ask_map)
        self.trusted_bid_floor = min(bid_map) if bid_map else None
        self.trusted_ask_ceiling = max(ask_map) if ask_map else None
        entries: list[tuple[OrderSide, Decimal, Decimal]] = [
            (OrderSide.BUY, p, q) for p, q in bid_map.items()
        ] + [
            (OrderSide.SELL, p, q) for p, q in ask_map.items()
        ]
        deltas = [
            OrderBookDelta(
                instrument.id,
                BookAction.CLEAR,
                BookOrder(OrderSide.BUY, Price.from_decimal_dp(Decimal(0), p_dp), Quantity.from_decimal_dp(Decimal(0), s_dp), 0),
                RecordFlag.F_SNAPSHOT.value | (RecordFlag.F_LAST.value if not entries else 0),
                self.last_update_id,
                ts_event,
                ts_init,
            )
        ]
        for idx, (side, px, qty) in enumerate(entries):
            is_last = idx == len(entries) - 1
            flags = RecordFlag.F_SNAPSHOT.value | (RecordFlag.F_LAST.value if is_last else 0)
            order = BookOrder(side, Price.from_decimal_dp(px, p_dp), Quantity.from_decimal_dp(qty, s_dp), 0)
            deltas.append(
                OrderBookDelta(
                    instrument.id,
                    BookAction.ADD,
                    order,
                    flags,
                    self.last_update_id,
                    ts_event,
                    ts_init,
                )
            )
        return OrderBookDeltas(instrument.id, deltas)

    def on_gap(self, instrument: Any, ts_event: int, ts_init: int) -> Any:
        self.synced = False
        self.bridged = False
        self.gaps_detected += 1
        clear = self.make_clear_deltas(instrument.id, ts_event, ts_init)
        self.reset()
        return clear

    def reset(self) -> None:
        self.synced = False
        self.bridged = False
        self.last_update_id = None
        self.trusted_bid_floor = None
        self.trusted_ask_ceiling = None
        self.isolated_deep_bids.clear()
        self.isolated_deep_asks.clear()
        self.isolated_provenance.clear()
        self.incomplete_top_k = False
        self._live_bids.clear()
        self._live_asks.clear()
        self._snapshot_bid_count = 0
        self._snapshot_ask_count = 0
        self._last_accepted_packet = None

    def seed_snapshot_id(
        self,
        last_update_id: int,
        *,
        trusted_bid_floor: Decimal | None = None,
        trusted_ask_ceiling: Decimal | None = None,
    ) -> None:
        self.reset()
        self.last_update_id = int(last_update_id)
        self.trusted_bid_floor = trusted_bid_floor
        self.trusted_ask_ceiling = trusted_ask_ceiling

    def step_sequence(
        self,
        *,
        market: Market,
        first_update_id: int,
        final_update_id: int,
        previous_final_update_id: int | None,
        quality_flags: tuple[str, ...] = (),
        bids: Iterable[tuple[Decimal, Decimal]] | None = None,
        asks: Iterable[tuple[Decimal, Decimal]] | None = None,
    ) -> tuple[bool, bool]:
        """Validate & advance L2 sequence state matching Binance / Projection / Nautilus contracts.

        Returns ``(apply_levels, gap_detected)``.
        - Any drop/gap/malformed quality flag clears state and returns ``(False, True)``.
        - Verbatim re-transmission immediately following acceptance is idempotent ``(False, False)``
          while staying ``synced=True``; same-UID different content triggers a conflict gap.
        - USD-M seam ``u == lastUpdateId`` bridges cleanly without double-applying in-band snapshot
          levels, while isolating strictly deeper levels with unknown-domain provenance.
        """
        bad_flags = [f for f in quality_flags if _is_bad_quality_flag(f)]
        if bad_flags:
            self.gaps_detected += 1
            self.last_gap_reason = str(bad_flags[0])
            self.reset()
            return False, True
        if self.last_update_id is None:
            return False, False

        pkt_digest = self._packet_digest(bids, asks)
        if self.bridged and self._last_accepted_packet is not None:
            prev_U, prev_u, prev_pu, prev_dig = self._last_accepted_packet
            if int(first_update_id) == prev_U and int(final_update_id) == prev_u and previous_final_update_id == prev_pu:
                if pkt_digest is None or prev_dig is None or pkt_digest == prev_dig:
                    return False, False
                self.gaps_detected += 1
                self.last_gap_reason = "uid_content_conflict"
                self.reset()
                return False, True

        snap_or_prev = self.last_update_id
        if not self.bridged:
            if market == Market.USDM:
                if final_update_id < snap_or_prev:
                    return False, False
                if first_update_id > snap_or_prev:
                    self.gaps_detected += 1
                    self.last_gap_reason = "usdm_initial_first_update_above_snapshot"
                    self.reset()
                    return False, True
                self.bridged = True
                self.synced = True
                self._last_accepted_packet = (int(first_update_id), int(final_update_id), previous_final_update_id, pkt_digest)
                if final_update_id == snap_or_prev:
                    # Isolate any strictly deeper levels outside finite snapshot bounds without double-applying snapshot band.
                    for p, q in (bids or ()):
                        pd, qd = Decimal(p), Decimal(q)
                        if qd > 0 and self.trusted_bid_floor is not None and pd < self.trusted_bid_floor:
                            self.isolated_deep_bids[pd] = qd
                            if "usdm_seam_beyond_snapshot_trusted_band" not in self.isolated_provenance:
                                self.isolated_provenance.append("usdm_seam_beyond_snapshot_trusted_band")
                    for p, q in (asks or ()):
                        pd, qd = Decimal(p), Decimal(q)
                        if qd > 0 and self.trusted_ask_ceiling is not None and pd > self.trusted_ask_ceiling:
                            self.isolated_deep_asks[pd] = qd
                            if "usdm_seam_beyond_snapshot_trusted_band" not in self.isolated_provenance:
                                self.isolated_provenance.append("usdm_seam_beyond_snapshot_trusted_band")
                    return False, False
            else:
                if final_update_id <= snap_or_prev:
                    return False, False
                if first_update_id > snap_or_prev + 1:
                    self.gaps_detected += 1
                    self.last_gap_reason = "spot_initial_first_update_gap"
                    self.reset()
                    return False, True
                self.bridged = True
                self.synced = True
        else:
            if market == Market.USDM:
                if previous_final_update_id is None or previous_final_update_id != snap_or_prev:
                    self.gaps_detected += 1
                    self.last_gap_reason = "usdm_pu_mismatch"
                    self.reset()
                    return False, True
                if final_update_id <= snap_or_prev:
                    return False, False
            else:
                if final_update_id <= snap_or_prev:
                    return False, False
                if first_update_id > snap_or_prev + 1:
                    self.gaps_detected += 1
                    self.last_gap_reason = "spot_sequence_gap"
                    self.reset()
                    return False, True

        self.last_update_id = int(final_update_id)
        self._last_accepted_packet = (int(first_update_id), int(final_update_id), previous_final_update_id, pkt_digest)
        return True, False

    def apply_depth_update(
        self,
        *,
        market: Market,
        instrument: Any,
        first_update_id: int,
        final_update_id: int,
        previous_final_update_id: int | None,
        bids: Iterable[tuple[Decimal, Decimal]],
        asks: Iterable[tuple[Decimal, Decimal]],
        ts_event: int,
        ts_init: int,
        quality_flags: tuple[str, ...] = (),
    ) -> tuple[Any | None, bool]:
        """Bridge one diff_depth update; returns (OrderBookDeltas | None, gap_detected)."""
        from nautilus_trader.model import (
            BookAction,
            BookOrder,
            OrderBookDelta,
            OrderBookDeltas,
            OrderSide,
            Price,
            Quantity,
            RecordFlag,
        )

        bids_list = list(bids)
        asks_list = list(asks)
        prev_uid_for_clear = self.last_update_id
        apply_levels, gap_detected = self.step_sequence(
            market=market,
            first_update_id=first_update_id,
            final_update_id=final_update_id,
            previous_final_update_id=previous_final_update_id,
            quality_flags=quality_flags,
            bids=bids_list,
            asks=asks_list,
        )
        if gap_detected:
            from nautilus_trader.model import (
                BookAction as BA,
                BookOrder as BO,
                OrderBookDelta as OBD,
                OrderBookDeltas as OBDs,
                OrderSide as OS,
                Price as P,
                Quantity as Q,
                RecordFlag as RF,
            )

            clear = OBD(
                instrument.id,
                BA.CLEAR,
                BO(OS.BUY, P.from_str("0"), Q.from_str("0"), 0),
                RF.F_LAST.value,
                prev_uid_for_clear or 0,
                ts_event,
                ts_init,
            )
            return OBDs(instrument.id, [clear]), True
        if not apply_levels:
            return None, False

        used_uid = int(self.last_update_id or final_update_id)
        p_dp = instrument.price_precision
        s_dp = instrument.size_precision
        raw_changes: list[tuple[OrderSide, Decimal, Decimal]] = [
            (OrderSide.BUY, Decimal(p), Decimal(q)) for p, q in bids_list
        ] + [
            (OrderSide.SELL, Decimal(p), Decimal(q)) for p, q in asks_list
        ]
        # Track live visible book & detect top-K exhaustion past finite snapshot trusted boundary
        for p, q in bids_list:
            pd, qd = Decimal(p), Decimal(q)
            if qd == 0:
                self._live_bids.pop(pd, None)
                if self.trusted_bid_floor is not None and pd >= self.trusted_bid_floor and len(self._live_bids) < min(self._snapshot_bid_count, 5):
                    self.incomplete_top_k = True
            else:
                self._live_bids[pd] = qd
        for p, q in asks_list:
            pd, qd = Decimal(p), Decimal(q)
            if qd == 0:
                self._live_asks.pop(pd, None)
                if self.trusted_ask_ceiling is not None and pd <= self.trusted_ask_ceiling and len(self._live_asks) < min(self._snapshot_ask_count, 5):
                    self.incomplete_top_k = True
            else:
                self._live_asks[pd] = qd
        if not raw_changes:
            return None, False

        deltas = []
        for idx, (side, px, qty) in enumerate(raw_changes):
            is_last = idx == len(raw_changes) - 1
            action = BookAction.DELETE if qty == 0 else BookAction.UPDATE
            flags = RecordFlag.F_LAST.value if is_last else 0
            order = BookOrder(side, Price.from_decimal_dp(px, p_dp), Quantity.from_decimal_dp(qty, s_dp), 0)
            deltas.append(
                OrderBookDelta(
                    instrument.id,
                    action,
                    order,
                    flags,
                    used_uid,
                    ts_event,
                    ts_init,
                )
            )
        return OrderBookDeltas(instrument.id, deltas), False


def bmd_mark_price_to_nautilus(
    ev: MarkPriceEvent,
    instrument: Any,
    *,
    delay_ns: int = 0,
    funding_interval_minutes: int | None = None,
) -> tuple[Any, Any]:
    """Convert BMD MarkPriceEvent -> (MarkPriceUpdate, FundingRateUpdate) without inventing interval."""
    from nautilus_trader.model import FundingRateUpdate, MarkPriceUpdate, Price

    if ev.receive_time_utc_ns is None or ev.receive_time_utc_ns <= 0:
        raise ValueError("MarkPriceEvent missing receive_time_utc_ns")
    ts_event = ev.exchange_event_time_ms * 1_000_000 if ev.exchange_event_time_ms is not None else ev.receive_time_utc_ns
    ts_init = ev.receive_time_utc_ns + delay_ns
    mp = MarkPriceUpdate(
        instrument_id=instrument.id,
        value=Price.from_decimal_dp(Decimal(ev.mark_price), instrument.price_precision),
        ts_event=ts_event,
        ts_init=ts_init,
    )
    fr = FundingRateUpdate(
        instrument_id=instrument.id,
        rate=Decimal(ev.funding_rate),
        ts_event=ts_event,
        ts_init=ts_init,
        interval=funding_interval_minutes,
        next_funding_ns=ev.next_funding_time_ms * 1_000_000,
    )
    return mp, fr


def bmd_liquidation_to_custom_data(ev: LiquidationEvent, *, delay_ns: int = 0) -> Any:
    """Convert BMD LiquidationEvent -> CustomData(BmdLiquidation)."""
    if ev.receive_time_utc_ns is None or ev.receive_time_utc_ns <= 0:
        raise ValueError("LiquidationEvent missing receive_time_utc_ns")
    ts_event = ev.order_trade_time_ms * 1_000_000
    ts_init = ev.receive_time_utc_ns + delay_ns
    payload = BmdLiquidationData(
        market=ev.market.value,
        symbol=ev.symbol,
        side=ev.side,
        order_type=ev.order_type,
        time_in_force=ev.time_in_force,
        original_quantity=str(ev.original_quantity),
        price=str(ev.price),
        average_price=str(ev.average_price) if ev.average_price is not None else None,
        order_status=ev.order_status,
        last_filled_quantity=str(ev.last_filled_quantity),
        accumulated_filled_quantity=str(ev.accumulated_filled_quantity),
        order_trade_time_ms=ev.order_trade_time_ms,
        ts_event=ts_event,
        ts_init=ts_init,
        delivery_seq=ev.delivery_seq,
    )
    return wrap_custom_data(BMD_LIQUIDATION_DATATYPE, payload)


def bmd_reference_to_custom_data(ev: ReferenceObservationEvent, *, delay_ns: int = 0) -> Any:
    """Convert BMD ReferenceObservationEvent -> CustomData(BmdReference)."""
    ts_init_base = ev.receive_time_utc_ns or ev.observe_time_utc_ns
    if ts_init_base is None or ts_init_base <= 0:
        raise ValueError("ReferenceObservationEvent missing receive/observe timestamp")
    ts_event = ev.source_time_ms * 1_000_000 if ev.source_time_ms is not None else ts_init_base
    ts_init = ts_init_base + delay_ns
    payload = BmdReferenceData(
        market=ev.market.value,
        symbol=ev.symbol,
        source_kind=ev.source_kind,
        status=ev.status,
        payload_json=ev.payload_json,
        source_time_ms=ev.source_time_ms,
        funding_rate_settled=str(ev.funding_rate_settled) if ev.funding_rate_settled is not None else None,
        funding_time_ms=ev.funding_time_ms,
        tick_size=str(ev.tick_size) if ev.tick_size is not None else None,
        step_size=str(ev.step_size) if ev.step_size is not None else None,
        min_notional=str(ev.min_notional) if ev.min_notional is not None else None,
        ts_event=ts_event,
        ts_init=ts_init,
        delivery_seq=ev.delivery_seq,
    )
    return wrap_custom_data(BMD_REFERENCE_DATATYPE, payload)


def events_to_nautilus_data(
    events: Iterable[FeedEvent],
    instruments: dict[tuple[Market, str], Any],
    *,
    delay_ns: int = 0,
    deduplicate_trades: bool = True,
    include_funding_from_mark_price: bool = False,
) -> NautilusConversionSummary:
    """Convert typed BMD FeedEvents to Nautilus data objects preserving delivery order."""
    data: list[Any] = []
    quote_prov: list[dict[str, Any]] = []
    proxy_count = 0
    health_count = 0
    dedup = AggTradeDeduplicator()
    bridges: dict[tuple[Market, str], L2SequenceBridge] = {}
    for ev in events:
        if isinstance(ev, LiquidationEvent):
            data.append(bmd_liquidation_to_custom_data(ev, delay_ns=delay_ns))
            continue
        if isinstance(ev, ReferenceObservationEvent):
            data.append(bmd_reference_to_custom_data(ev, delay_ns=delay_ns))
            continue

        key = (ev.market, ev.symbol)
        inst = instruments.get(key)
        if inst is None:
            continue
        if isinstance(ev, BookTickerEvent):
            tick, prov = bmd_book_ticker_to_quote_tick(ev, inst, delay_ns=delay_ns)
            if prov["ts_event_source"] == "capture_receive_proxy":
                proxy_count += 1
            data.append(tick)
            quote_prov.append(prov)
        elif isinstance(ev, AggTradeEvent):
            if deduplicate_trades and not dedup.check_and_add(ev.market, ev.symbol, ev.aggregate_trade_id):
                continue
            data.append(bmd_agg_trade_to_trade_tick(ev, inst, delay_ns=delay_ns))
        elif isinstance(ev, OrderBookSnapshotEvent):
            if ev.receive_time_utc_ns is None or ev.receive_time_utc_ns <= 0:
                continue
            bridge = bridges.setdefault(key, L2SequenceBridge())
            ts_ev = ev.exchange_event_time_ms * 1_000_000 if ev.exchange_event_time_ms is not None else ev.receive_time_utc_ns
            data.append(
                bridge.apply_snapshot(
                    instrument=inst,
                    bids=ev.bids,
                    asks=ev.asks,
                    last_update_id=ev.last_update_id,
                    ts_event=ts_ev,
                    ts_init=ev.receive_time_utc_ns + delay_ns,
                )
            )
        elif isinstance(ev, DepthUpdateEvent):
            if ev.receive_time_utc_ns is None or ev.receive_time_utc_ns <= 0:
                continue
            bridge = bridges.setdefault(key, L2SequenceBridge())
            ts_ev, _ = resolve_event_ts_ns(
                ev.market,
                stream=Stream.DIFF_DEPTH,
                receive_time_utc_ns=ev.receive_time_utc_ns,
                exchange_event_time_ms=ev.exchange_event_time_ms,
                exchange_transaction_time_ms=ev.exchange_transaction_time_ms,
            )
            ts_in = ev.receive_time_utc_ns + delay_ns
            deltas, gap_hit = bridge.apply_depth_update(
                market=ev.market,
                instrument=inst,
                first_update_id=ev.first_update_id,
                final_update_id=ev.final_update_id,
                previous_final_update_id=ev.previous_final_update_id,
                bids=ev.bids,
                asks=ev.asks,
                ts_event=ts_ev,
                ts_init=ts_in,
                quality_flags=ev.quality_flags,
            )
            if deltas is not None:
                data.append(deltas)
            if gap_hit:
                health_count += 1
                data.append(
                    bmd_health_to_stream_quality(
                        StreamHealthEvent(
                            venue=ev.venue,
                            market=ev.market,
                            symbol=ev.symbol,
                            stream=Stream.DIFF_DEPTH,
                            status="GAP",
                            reason="l2_sequence_gap",
                            observed_time_utc_ns=ev.receive_time_utc_ns,
                        ),
                        delay_ns=delay_ns,
                    )
                )
        elif isinstance(ev, MarkPriceEvent):
            mp, fr = bmd_mark_price_to_nautilus(ev, inst, delay_ns=delay_ns)
            data.append(mp)
            if include_funding_from_mark_price:
                data.append(fr)
        elif isinstance(ev, StreamHealthEvent):
            health_count += 1
            if ev.stream == Stream.DIFF_DEPTH and ev.status in ("GAP", "STALE") and key in bridges:
                data.append(bridges[key].on_gap(inst, ev.observed_time_utc_ns, ev.observed_time_utc_ns + delay_ns))
            data.append(bmd_health_to_stream_quality(ev, delay_ns=delay_ns))
    return NautilusConversionSummary(
        data=data,
        quote_provenance=quote_prov,
        proxy_ts_event_count=proxy_count,
        health_events_count=health_count,
    )


__all__ = [
    "AggTradeDeduplicator",
    "L2SequenceBridge",
    "NautilusConversionSummary",
    "RawEnvelopeRecord",
    "RecorderArtifactError",
    "VerifiedChunkRef",
    "bmd_agg_trade_to_trade_tick",
    "bmd_book_ticker_to_quote_tick",
    "bmd_health_to_instrument_status",
    "bmd_health_to_stream_quality",
    "bmd_liquidation_to_custom_data",
    "bmd_mark_price_to_nautilus",
    "bmd_reference_to_custom_data",
    "events_to_nautilus_data",
    "inspect_recorder_cache",
    "iter_raw_chunk_records",
    "load_mcp_export_chunks",
    "load_partition_chunks",
    "read_recorder_events",
    "resolve_event_ts_ns",
    "verify_sealed_zstd_artifact",
]
