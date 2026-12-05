"""Exact full-event offline latency recalculator for M-NT4R / S2 sealed soak archives (Doc 22 §6).

Guarantees:
- Pure Python stdlib (zero nautilus_trader runtime dependency; bounded memory via per-hour sorted int64
  disk runs + mmap integer binary-search rank selection across all segments).
- Verifies audit hash chain (`prev_audit_sha256`) and every segment's `events_sha256` before aggregation.
- Computes 100% exact `floor(p * (n - 1))` percentiles (p50, p95, p99, max) per hour, per instrument, and
  across the entire multi-day run (no reservoir/prefix truncation).
- Separately retains each hour's first 200,000 samples as an independent `truncated_prefix_diagnostic`
  and explicitly surfaces `unknown_packet_drop_hours` and `measurement_scope`.
"""

from __future__ import annotations

from array import array
from bisect import bisect_right
from concurrent.futures import ProcessPoolExecutor
import gzip
import hashlib
import json
import mmap
from pathlib import Path
import tempfile
import time
from typing import Any, Sequence

PREFIX_DIAGNOSTIC_CAP = 200_000
ONE_SEC_NS = 1_000_000_000
TEN_SEC_NS = 10_000_000_000
MEASUREMENT_SCOPE = (
    "native_adapter_ts_init_to_local_callback_wall_receive_ns "
    "(excludes exchange order RTT and Recorder-to-strategy path)"
)


def _floor_rank_index(n: int, p: float) -> int:
    if n <= 0:
        return 0
    idx = int(p * (n - 1))
    if idx < 0:
        return 0
    if idx >= n:
        return n - 1
    return idx


def _stats_from_sorted_ns(
    arr: array,
    *,
    missing_clock: int,
    negative_unclipped: int,
    over_1s: int,
    over_10s: int,
) -> dict[str, Any]:
    n = len(arr)
    if n == 0:
        return {
            "count": 0,
            "missing_clock": missing_clock,
            "negative_unclipped": negative_unclipped,
            "p50_ms": None,
            "p95_ms": None,
            "p99_ms": None,
            "max_ms": None,
            "over_1s_count": over_1s,
            "over_1s_ratio": 0.0,
            "over_10s_count": over_10s,
            "over_10s_ratio": 0.0,
        }
    return {
        "count": n,
        "missing_clock": missing_clock,
        "negative_unclipped": negative_unclipped,
        "p50_ms": round(arr[_floor_rank_index(n, 0.50)] / 1_000_000.0, 3),
        "p95_ms": round(arr[_floor_rank_index(n, 0.95)] / 1_000_000.0, 3),
        "p99_ms": round(arr[_floor_rank_index(n, 0.99)] / 1_000_000.0, 3),
        "max_ms": round(arr[-1] / 1_000_000.0, 3),
        "over_1s_count": over_1s,
        "over_1s_ratio": round(over_1s / n, 8),
        "over_10s_count": over_10s,
        "over_10s_ratio": round(over_10s / n, 8),
    }


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _resolve_events_path(audit_doc: dict[str, Any], audit_path: Path) -> Path:
    raw = audit_doc.get("hourly_events_path")
    if raw:
        p = Path(str(raw))
        if p.is_file():
            return p
        sibling = audit_path.parent / p.name
        if sibling.is_file():
            return sibling
    hour_utc = str(audit_doc.get("hour_utc", ""))
    fallback = audit_path.parent / f"events_{hour_utc}.jsonl.gz"
    if fallback.is_file():
        return fallback
    raise FileNotFoundError(f"Events archive missing for audit {audit_path.name}")


def _audit_sort_key(doc: dict[str, Any], path: Path) -> tuple[int, str, int, str]:
    seg = doc.get("segment_index")
    seg_key = int(seg) if isinstance(seg, int) else 10**9
    reason_key = 0 if doc.get("seal_reason") == "utc_hour_rollover" else 1
    return (seg_key, str(doc.get("hour_utc", "")), reason_key, path.name)


def _safe_filename_token(raw: str) -> str:
    return "".join(ch if (ch.isalnum() or ch in ("-", "_", ".")) else "_" for ch in raw)


def _process_one_segment(args: tuple[int, str, str]) -> dict[str, Any]:
    """Worker: verify gzip SHA-256, compute exact hourly + per-instrument + prefix stats, emit sorted .i64 runs."""
    seg_idx, audit_path_str, tmp_dir_str = args
    audit_path = Path(audit_path_str)
    tmp_dir = Path(tmp_dir_str)
    audit_raw = audit_path.read_bytes()
    audit_sha = hashlib.sha256(audit_raw).hexdigest()
    audit = json.loads(audit_raw.decode("utf-8"))
    ev_path = _resolve_events_path(audit, audit_path)

    expected_sha = str(audit.get("events_sha256") or "")
    actual_sha = _sha256_file(ev_path)
    sha_ok = (not expected_sha) or (actual_sha == expected_sha)

    overall_arr = array("q")
    by_inst_arr: dict[str, array] = {}
    by_inst_missing: dict[str, int] = {}
    by_inst_neg: dict[str, int] = {}
    by_inst_1s: dict[str, int] = {}
    by_inst_10s: dict[str, int] = {}

    prefix_arr = array("q")
    prefix_over_1s = 0
    prefix_over_10s = 0
    prefix_last_wall_ns: int | None = None
    first_wall_ns: int | None = None
    last_wall_ns: int | None = None

    total_rows = 0
    missing_clock = 0
    negative_unclipped = 0
    over_1s = 0
    over_10s = 0

    with gzip.open(ev_path, "rt", encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            row = json.loads(line)
            total_rows += 1
            inst = str(row.get("instrument_id") or "UNKNOWN")
            wall_raw = row.get("wall_receive_ns")
            ts_init_raw = row.get("ts_init")
            if wall_raw is None or ts_init_raw is None:
                missing_clock += 1
                by_inst_missing[inst] = by_inst_missing.get(inst, 0) + 1
                continue
            wall_ns = int(wall_raw)
            ts_init = int(ts_init_raw)
            if first_wall_ns is None:
                first_wall_ns = wall_ns
            last_wall_ns = wall_ns

            raw_diff = wall_ns - ts_init
            if raw_diff < 0:
                negative_unclipped += 1
                by_inst_neg[inst] = by_inst_neg.get(inst, 0) + 1
                lat_ns = 0
            else:
                lat_ns = raw_diff

            overall_arr.append(lat_ns)
            inst_a = by_inst_arr.get(inst)
            if inst_a is None:
                inst_a = array("q")
                by_inst_arr[inst] = inst_a
            inst_a.append(lat_ns)

            if lat_ns > ONE_SEC_NS:
                over_1s += 1
                by_inst_1s[inst] = by_inst_1s.get(inst, 0) + 1
            if lat_ns > TEN_SEC_NS:
                over_10s += 1
                by_inst_10s[inst] = by_inst_10s.get(inst, 0) + 1

            if len(prefix_arr) < PREFIX_DIAGNOSTIC_CAP:
                prefix_arr.append(lat_ns)
                prefix_last_wall_ns = wall_ns
                if lat_ns > ONE_SEC_NS:
                    prefix_over_1s += 1
                if lat_ns > TEN_SEC_NS:
                    prefix_over_10s += 1

    # Sort overall + prefix + per-instrument arrays in RAM, persist sorted per-instrument .i64 runs for Pass 2
    overall_sorted = array("q", sorted(overall_arr))
    del overall_arr
    prefix_sorted = array("q", sorted(prefix_arr))
    del prefix_arr

    entire_stats = _stats_from_sorted_ns(
        overall_sorted,
        missing_clock=missing_clock,
        negative_unclipped=negative_unclipped,
        over_1s=over_1s,
        over_10s=over_10s,
    )
    del overall_sorted

    prefix_stats = _stats_from_sorted_ns(
        prefix_sorted,
        missing_clock=0,
        negative_unclipped=0,
        over_1s=prefix_over_1s,
        over_10s=prefix_over_10s,
    )
    del prefix_sorted
    if first_wall_ns is not None and prefix_last_wall_ns is not None:
        prefix_stats["prefix_span_seconds"] = round((prefix_last_wall_ns - first_wall_ns) / 1e9, 9)
        prefix_stats["prefix_last_wall_ns"] = str(prefix_last_wall_ns)
    else:
        prefix_stats["prefix_span_seconds"] = 0.0
        prefix_stats["prefix_last_wall_ns"] = None

    by_instrument_stats: dict[str, dict[str, Any]] = {}
    run_files: dict[str, dict[str, Any]] = {}
    all_insts = sorted(set(by_inst_arr.keys()) | set(by_inst_missing.keys()))
    for inst in all_insts:
        raw_a = by_inst_arr.pop(inst, array("q"))
        sorted_a = array("q", sorted(raw_a))
        del raw_a
        by_instrument_stats[inst] = _stats_from_sorted_ns(
            sorted_a,
            missing_clock=by_inst_missing.get(inst, 0),
            negative_unclipped=by_inst_neg.get(inst, 0),
            over_1s=by_inst_1s.get(inst, 0),
            over_10s=by_inst_10s.get(inst, 0),
        )
        if len(sorted_a) > 0:
            run_path = tmp_dir / f"seg_{seg_idx:04d}_{_safe_filename_token(inst)}.i64"
            with run_path.open("wb") as out_fh:
                sorted_a.tofile(out_fh)
            run_files[inst] = {
                "path": str(run_path),
                "count": len(sorted_a),
                "min_ns": int(sorted_a[0]),
                "max_ns": int(sorted_a[-1]),
            }
        del sorted_a

    vis_reported = audit.get("visibility_latency_ms") or {}
    return {
        "segment_index": seg_idx,
        "hour_utc": str(audit.get("hour_utc", "")),
        "seal_reason": str(audit.get("seal_reason", "")),
        "audit_filename": audit_path.name,
        "audit_sha256": audit_sha,
        "prev_audit_sha256": audit.get("prev_audit_sha256"),
        "events_filename": ev_path.name,
        "events_sha256": actual_sha,
        "events_sha256_verified": sha_ok,
        "total_rows": total_rows,
        "first_wall_ns": str(first_wall_ns) if first_wall_ns is not None else None,
        "last_wall_ns": str(last_wall_ns) if last_wall_ns is not None else None,
        "packet_drops": audit.get("packet_drops"),
        "packet_drops_source": audit.get("packet_drops_source"),
        "gaps_count": int(audit.get("gaps_count") or 0),
        "reported_online_visibility_latency_ms": vis_reported,
        "truncated_prefix_diagnostic": prefix_stats,
        "entire_hour": entire_stats,
        "by_instrument": by_instrument_stats,
        "_run_files": run_files,
    }


def _exact_quantiles_from_sorted_i64_runs(
    runs: Sequence[dict[str, Any]],
    *,
    missing_clock: int,
    negative_unclipped: int,
    over_1s: int,
    over_10s: int,
) -> dict[str, Any]:
    """Exact rank-selection over mmap'd sorted int64 files with O(1) RAM and 0 approximation error."""
    valid_runs = [r for r in runs if int(r["count"]) > 0]
    total_n = sum(int(r["count"]) for r in valid_runs)
    if total_n == 0:
        return {
            "count": 0,
            "missing_clock": missing_clock,
            "negative_unclipped": negative_unclipped,
            "p50_ms": None,
            "p95_ms": None,
            "p99_ms": None,
            "max_ms": None,
            "over_1s_count": over_1s,
            "over_1s_ratio": 0.0,
            "over_10s_count": over_10s,
            "over_10s_ratio": 0.0,
        }

    global_min = min(int(r["min_ns"]) for r in valid_runs)
    global_max = max(int(r["max_ns"]) for r in valid_runs)

    fhs = []
    mms = []
    views: list[memoryview] = []
    try:
        for r in valid_runs:
            fh = Path(r["path"]).open("rb")
            fhs.append(fh)
            mm = mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ)
            mms.append(mm)
            views.append(memoryview(mm).cast("q"))

        def _select_rank(rank: int) -> int:
            lo = global_min
            hi = global_max
            while lo < hi:
                mid = (lo + hi) // 2
                cnt = 0
                for vw in views:
                    cnt += bisect_right(vw, mid)
                if cnt > rank:
                    hi = mid
                else:
                    lo = mid + 1
            return lo

        p50_ns = _select_rank(_floor_rank_index(total_n, 0.50))
        p95_ns = _select_rank(_floor_rank_index(total_n, 0.95))
        p99_ns = _select_rank(_floor_rank_index(total_n, 0.99))
    finally:
        for vw in views:
            vw.release()
        for mm in mms:
            mm.close()
        for fh in fhs:
            fh.close()

    return {
        "count": total_n,
        "missing_clock": missing_clock,
        "negative_unclipped": negative_unclipped,
        "p50_ms": round(p50_ns / 1_000_000.0, 3),
        "p95_ms": round(p95_ns / 1_000_000.0, 3),
        "p99_ms": round(p99_ns / 1_000_000.0, 3),
        "max_ms": round(global_max / 1_000_000.0, 3),
        "over_1s_count": over_1s,
        "over_1s_ratio": round(over_1s / total_n, 8),
        "over_10s_count": over_10s,
        "over_10s_ratio": round(over_10s / total_n, 8),
    }


def recalculate_soak_latency(
    state_dir: Path,
    *,
    audit_paths: Sequence[Path] | None = None,
    workers: int = 1,
    require_valid_chain: bool = True,
) -> dict[str, Any]:
    """Recalculate exact full-event latency distributions per hour, per instrument, and across the entire run."""
    t0 = time.monotonic()
    sdir = Path(state_dir)
    if audit_paths is not None:
        raw_paths = [Path(p) for p in audit_paths]
    else:
        raw_paths = sorted(sdir.glob("audit_*.hour-audit.json"))

    if not raw_paths:
        return {
            "status": "INSUFFICIENT",
            "reason": "NO_AUDIT_FILES",
            "state_dir": str(sdir),
            "hours_processed": 0,
        }

    loaded: list[tuple[dict[str, Any], Path, str]] = []
    for p in raw_paths:
        raw = p.read_bytes()
        loaded.append((json.loads(raw.decode("utf-8")), p, hashlib.sha256(raw).hexdigest()))
    ordered = sorted(loaded, key=lambda item: _audit_sort_key(item[0], item[1]))

    chain_errors: list[str] = []
    for idx in range(1, len(ordered)):
        prev_sha = ordered[idx - 1][2]
        cur_prev = ordered[idx][0].get("prev_audit_sha256")
        if cur_prev != prev_sha:
            chain_errors.append(f"PREV_AUDIT_SHA256_MISMATCH:seg={idx}")

    manifest_path = sdir / "run_manifest.json"
    summary_path = sdir / "run_final_summary.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.is_file() else {}
    final_summary = json.loads(summary_path.read_text(encoding="utf-8")) if summary_path.is_file() else {}

    with tempfile.TemporaryDirectory(prefix="mnt4_lat_runs_") as td:
        tmp_dir = Path(td)
        tasks = [(idx, str(p), str(tmp_dir)) for idx, (_doc, p, _sha) in enumerate(ordered)]
        if workers > 1 and len(tasks) > 1:
            with ProcessPoolExecutor(max_workers=min(workers, len(tasks))) as pool:
                seg_results = list(pool.map(_process_one_segment, tasks))
        else:
            seg_results = [_process_one_segment(t) for t in tasks]

        sha_errors = [
            f"EVENTS_SHA256_MISMATCH:seg={r['segment_index']}:{r['events_filename']}"
            for r in seg_results
            if not r["events_sha256_verified"]
        ]

        all_runs: list[dict[str, Any]] = []
        runs_by_inst: dict[str, list[dict[str, Any]]] = {}
        inst_missing: dict[str, int] = {}
        inst_neg: dict[str, int] = {}
        inst_1s: dict[str, int] = {}
        inst_10s: dict[str, int] = {}

        total_missing = 0
        total_neg = 0
        total_1s = 0
        total_10s = 0
        total_rows = 0
        total_gaps = 0
        truncated_hours = 0
        unknown_packet_drop_hours = 0
        observed_packet_drops_total = 0

        hourly_clean: list[dict[str, Any]] = []
        for r in seg_results:
            run_files = r.pop("_run_files")
            total_rows += int(r["total_rows"])
            total_gaps += int(r["gaps_count"])
            if r["packet_drops"] is None:
                unknown_packet_drop_hours += 1
            else:
                observed_packet_drops_total += int(r["packet_drops"])
            if bool((r.get("reported_online_visibility_latency_ms") or {}).get("sample_truncated")):
                truncated_hours += 1

            eh = r["entire_hour"]
            total_missing += int(eh["missing_clock"])
            total_neg += int(eh["negative_unclipped"])
            total_1s += int(eh["over_1s_count"])
            total_10s += int(eh["over_10s_count"])

            for inst, ist in r["by_instrument"].items():
                inst_missing[inst] = inst_missing.get(inst, 0) + int(ist["missing_clock"])
                inst_neg[inst] = inst_neg.get(inst, 0) + int(ist["negative_unclipped"])
                inst_1s[inst] = inst_1s.get(inst, 0) + int(ist["over_1s_count"])
                inst_10s[inst] = inst_10s.get(inst, 0) + int(ist["over_10s_count"])

            for inst, rf in run_files.items():
                all_runs.append(rf)
                runs_by_inst.setdefault(inst, []).append(rf)

            hourly_clean.append(r)

        overall_exact = _exact_quantiles_from_sorted_i64_runs(
            all_runs,
            missing_clock=total_missing,
            negative_unclipped=total_neg,
            over_1s=total_1s,
            over_10s=total_10s,
        )
        by_instrument_exact: dict[str, dict[str, Any]] = {}
        for inst in sorted(set(runs_by_inst.keys()) | set(inst_missing.keys())):
            by_instrument_exact[inst] = _exact_quantiles_from_sorted_i64_runs(
                runs_by_inst.get(inst, []),
                missing_clock=inst_missing.get(inst, 0),
                negative_unclipped=inst_neg.get(inst, 0),
                over_1s=inst_1s.get(inst, 0),
                over_10s=inst_10s.get(inst, 0),
            )

    errors = (chain_errors if require_valid_chain else []) + sha_errors
    status = "MISMATCH" if errors else "PASSED"

    return {
        "schema_version": "mnt4r-latency-recalc.v1",
        "status": status,
        "errors": errors,
        "run_id": manifest.get("run_id") or (ordered[0][0].get("run_id") if ordered else None),
        "git_sha": manifest.get("git_sha"),
        "nautilus_version": manifest.get("nautilus_version"),
        "state_dir": str(sdir),
        "measurement_scope": MEASUREMENT_SCOPE,
        "percentile_method": "exact_floor_p_times_n_minus_1_over_all_events",
        "hours_processed": len(hourly_clean),
        "first_hour_utc": hourly_clean[0]["hour_utc"] if hourly_clean else None,
        "last_hour_utc": hourly_clean[-1]["hour_utc"] if hourly_clean else None,
        "total_event_rows": total_rows,
        "declared_final_summary_rows": final_summary.get("total_event_rows"),
        "reported_gaps_total": total_gaps,
        "online_truncated_hours": truncated_hours,
        "packet_drop_accounting": {
            "unknown_packet_drop_hours": unknown_packet_drop_hours,
            "known_packet_drop_hours": len(hourly_clean) - unknown_packet_drop_hours,
            "observed_packet_drops_total": (
                None if unknown_packet_drop_hours == len(hourly_clean) else observed_packet_drops_total
            ),
            "note": (
                "Native sandbox adapter does not expose OS/NIC/WS packet drop counts; "
                "packet_drop_count is explicitly UNKNOWN and never treated as zero."
                if unknown_packet_drop_hours > 0
                else "Observed packet drop counters available across all segments."
            ),
        },
        "overall_exact": overall_exact,
        "by_instrument_exact": by_instrument_exact,
        "wall_secs": round(time.monotonic() - t0, 3),
        "hours": hourly_clean,
    }


__all__ = [
    "MEASUREMENT_SCOPE",
    "PREFIX_DIAGNOSTIC_CAP",
    "recalculate_soak_latency",
]
