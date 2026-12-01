"""As-of causal feature export and walk-forward model training for M-NT4.5."""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from bq_feature.engine import FeatureEngine, FeatureState
from bq_feed.events import ReferenceObservationEvent, StreamHealthEvent
from bq_model.bundle import DEFAULT_FEATURES, ModelBundle, fit_walk_forward_model

from .clocks import resolve_event_clock
from .datasets import load_frozen_dataset
from .experiments import get_experiment
from .store import ResearchWorkspaceStore, atomic_write_json, canonical_digest


def export_features(
    store: ResearchWorkspaceStore,
    *,
    dataset_id: str,
    feature_spec_id: str = "microstructure_v1",
    as_of_utc_ns: int | None = None,
    dependency_policy: str = "strict_no_gap",
    strict_receive_time: bool = False,
) -> dict[str, Any]:
    """Compute strictly as-of causal features from a frozen dataset and persist features.parquet."""
    manifest, events = load_frozen_dataset(store, dataset_id)
    clock_policy = str(manifest.get("clock_policy") or "recorder_receive_utc_ns")
    effective_strict = strict_receive_time or (not str(dependency_policy).startswith("exploratory"))
    eng = FeatureEngine(strict_receive_time=effective_strict)
    state = FeatureState()
    rows: list[dict[str, Any]] = []
    skipped_after_as_of = 0
    skipped_missing_clock = 0
    skipped_duplicate_ref = 0
    seen_ref_keys: set[tuple[Any, ...]] = set()

    # Order events monotonically by resolved visible_ns while strictly preserving input arrival order on ties.
    ordered_events: list[tuple[int, int, Any, Any]] = []
    for idx, ev in enumerate(events):
        clk = resolve_event_clock(ev, clock_policy=clock_policy)
        if clk.visible_ns is None:
            skipped_missing_clock += 1
            continue
        if as_of_utc_ns is not None and clk.visible_ns > int(as_of_utc_ns):
            skipped_after_as_of += 1
            continue
        ordered_events.append((clk.visible_ns, idx, ev, clk))
    ordered_events.sort(key=lambda item: (item[0], item[1]))

    for vis_ns, _idx, ev, clk in ordered_events:
        if isinstance(ev, StreamHealthEvent):
            eng.on_health(state, ev)
        elif isinstance(ev, ReferenceObservationEvent):
            ref_key = (
                ev.market.value,
                ev.symbol,
                ev.source_kind,
                ev.source_time_ms,
                ev.funding_time_ms,
                ev.payload_json,
                vis_ns,
            )
            if ref_key in seen_ref_keys:
                skipped_duplicate_ref += 1
                continue
            seen_ref_keys.add(ref_key)
            eng.update(state, ev)
        else:
            vec = eng.update(state, ev)
            if vec is not None:
                st = state.get(ev.market, ev.symbol)
                row = asdict(vec)
                row["timestamp_ns"] = int(vis_ns)
                row["health_epoch"] = st.health_epoch
                row["exchange_ts_ns"] = clk.exchange_ts_ns
                row["receive_ns"] = clk.receive_ns
                row["first_observed_ns"] = clk.first_observed_ns
                row["clock_quality"] = clk.clock_quality
                rows.append(row)

    schema = pa.schema(
        [
            ("delivery_seq", pa.int64()),
            ("timestamp_ns", pa.int64()),
            ("exchange_ts_ns", pa.int64()),
            ("receive_ns", pa.int64()),
            ("first_observed_ns", pa.int64()),
            ("clock_quality", pa.string()),
            ("market", pa.string()),
            ("symbol", pa.string()),
            ("health_valid", pa.bool_()),
            ("health_epoch", pa.int64()),
            ("mid_price", pa.float64()),
            ("spread_bps", pa.float64()),
            ("microprice", pa.float64()),
            ("bbo_imbalance", pa.float64()),
            ("ofi", pa.float64()),
            ("net_limit_flow", pa.float64()),
            ("pcvr", pa.float64()),
            ("sweep_cluster", pa.float64()),
            ("fragmentation", pa.float64()),
            ("fsi", pa.float64()),
            ("j_engine", pa.float64()),
            ("volume_clock_bars", pa.int64()),
            ("kline_1s_close", pa.float64()),
            ("kline_5s_close", pa.float64()),
        ]
    )

    feature_digest = canonical_digest(
        {
            "dataset_digest": manifest["dataset_digest"],
            "feature_spec_id": feature_spec_id,
            "clock_policy": clock_policy,
            "as_of_utc_ns": as_of_utc_ns,
            "dependency_policy": dependency_policy,
            "row_count": len(rows),
            "rows_digest": canonical_digest(rows),
        }
    )
    feature_artifact_id = f"feat-{feature_digest[:14]}"
    fdir = store.features_dir / feature_artifact_id
    fdir.mkdir(parents=True, exist_ok=True)
    pq_path = fdir / "features.parquet"
    if rows:
        cols = {f.name: [r[f.name] for r in rows] for f in schema}
        table = pa.table(cols, schema=schema)
    else:
        table = pa.table({f.name: pa.array([], type=f.type) for f in schema}, schema=schema)
    tmp_pq = fdir / f".tmp_features_{uuid4().hex[:8]}.parquet"
    pq.write_table(table, tmp_pq, compression="zstd")
    tmp_pq.replace(pq_path)

    healthy_count = sum(1 for r in rows if r["health_valid"])
    missingness_rate = round(1.0 - (healthy_count / len(rows)), 6) if rows else 1.0
    meta = {
        "schema_version": "bq-feature-artifact.v1",
        "feature_artifact_id": feature_artifact_id,
        "feature_digest": feature_digest,
        "dataset_id": dataset_id,
        "dataset_digest": manifest["dataset_digest"],
        "feature_spec_id": feature_spec_id,
        "clock_policy": clock_policy,
        "as_of_utc_ns": str(as_of_utc_ns) if as_of_utc_ns is not None else None,
        "dependency_policy": dependency_policy,
        "row_count": len(rows),
        "healthy_row_count": healthy_count,
        "unhealthy_or_missing_rate": missingness_rate,
        "skipped_after_as_of": skipped_after_as_of,
        "skipped_missing_clock": skipped_missing_clock + eng.skipped_missing_receive_time_count,
        "skipped_duplicate_reference": skipped_duplicate_ref,
        "min_visible_ts_ns": str(rows[0]["timestamp_ns"]) if rows else None,
        "max_visible_ts_ns": str(rows[-1]["timestamp_ns"]) if rows else None,
        "parquet_rel_path": f"features/{feature_artifact_id}/features.parquet",
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    atomic_write_json(fdir / "manifest.json", meta)
    return meta


def load_feature_rows_artifact(store: ResearchWorkspaceStore, feature_artifact_id: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    fdir = store.features_dir / feature_artifact_id
    mpath = fdir / "manifest.json"
    if not mpath.is_file():
        raise FileNotFoundError(f"Unknown feature_artifact_id: {feature_artifact_id}")
    meta = json.loads(mpath.read_text(encoding="utf-8"))
    tbl = pq.read_table(fdir / "features.parquet")
    rows = tbl.to_pylist()
    return meta, rows


def train_model_for_experiment(
    store: ResearchWorkspaceStore,
    *,
    experiment_id: str,
    dataset_id: str,
    feature_artifact_id: str | None = None,
    split_id: str = "wf_default",
    seed: int = 42,
    train_build_delay_ns: int = 0,
    n_splits: int | None = None,
    embargo_ns: int | None = None,
    model_id: str | None = None,
) -> dict[str, Any]:
    """Train purged+embargoed Walk-Forward ModelBundle with explicit simulated model_available_at_ns."""
    exp = get_experiment(store, experiment_id)
    ds_manifest, _ = load_frozen_dataset(store, dataset_id)
    if feature_artifact_id is None:
        feat_meta = export_features(store, dataset_id=dataset_id)
        feature_artifact_id = feat_meta["feature_artifact_id"]
    feat_meta, rows = load_feature_rows_artifact(store, feature_artifact_id)
    if feat_meta["dataset_digest"] != ds_manifest["dataset_digest"]:
        return {
            "status": "BLOCKED",
            "code": "DATASET_FEATURE_MISMATCH",
            "reason": f"Feature artifact belongs to {feat_meta['dataset_id']}, not {dataset_id}",
            "next_action": "Export features from the matching frozen dataset_id",
        }

    splits_cfg = exp.get("splits") or {}
    train_start_ns = splits_cfg.get("train_start_ns")
    val_end_ns = splits_cfg.get("val_end_ns")
    holdout_start_ns = splits_cfg.get("final_holdout_utc_ns")
    resolved_n_splits = int(n_splits if n_splits is not None else splits_cfg.get("n_splits", 3))
    resolved_embargo = int(embargo_ns if embargo_ns is not None else splits_cfg.get("embargo_ns", 1_000_000_000))
    horizon = int(exp.get("horizon_steps", 1))
    target_market = str(exp.get("market", ds_manifest.get("market", "SPOT")))
    target_symbol = str((exp.get("symbols") or ["BTCUSDT"])[0])

    # Segment rows strictly per (market, symbol) AND continuous healthy health_epoch AND before final holdout!
    segments: list[list[dict[str, Any]]] = [[]]
    last_epoch: int | None = None
    for r in rows:
        if str(r["market"]) != target_market or str(r["symbol"]) != target_symbol:
            continue
        ts = int(r["timestamp_ns"])
        if train_start_ns is not None and ts < int(train_start_ns):
            continue
        if holdout_start_ns is not None and ts >= int(holdout_start_ns):
            continue
        if val_end_ns is not None and ts >= int(val_end_ns):
            continue
        cur_ep = int(r.get("health_epoch", 0))
        if not r.get("health_valid", True):
            segments.append([])
            last_epoch = cur_ep
            continue
        if last_epoch is not None and cur_ep != last_epoch:
            segments.append([])
        last_epoch = cur_ep
        segments[-1].append(r)

    train_rows: list[dict[str, Any]] = []
    targets: list[float] = []
    label_end_times: list[int] = []
    for seg in segments:
        for i in range(len(seg) - horizon):
            p0 = float(seg[i]["mid_price"])
            p1 = float(seg[i + horizon]["mid_price"])
            ret_bps = ((p1 - p0) / p0) * 10_000.0 if p0 > 0 else 0.0
            train_rows.append(seg[i])
            targets.append(ret_bps)
            label_end_times.append(int(seg[i + horizon]["timestamp_ns"]))

    if len(train_rows) < 6:
        return {
            "status": "INSUFFICIENT",
            "promotable": False,
            "code": "INSUFFICIENT_CONTIGUOUS_SAMPLES",
            "reason": f"Only {len(train_rows)} valid contiguous healthy samples for {target_market}:{target_symbol}; need >= 6",
            "folds_evaluated": 0,
            "oos_mse": None,
            "oos_corr": None,
        }

    fnames = tuple(exp.get("features") or DEFAULT_FEATURES)
    mid_name = model_id or f"mdl-{canonical_digest([experiment_id, feature_artifact_id, split_id, seed])[:12]}"
    bundle, report = fit_walk_forward_model(
        train_rows,
        targets,
        label_end_times,
        model_id=mid_name,
        models_root=store.models_dir,
        feature_names=fnames,
        n_splits=resolved_n_splits,
        embargo_ns=resolved_embargo,
        market=target_market,
        symbol=target_symbol,
    )
    built_at_utc = datetime.now(timezone.utc).isoformat()
    model_available_at_ns = int(report.trained_until_ns) + int(train_build_delay_ns)

    meta_record = {
        "schema_version": "bq-model-training.v1",
        "model_id": bundle.model_id,
        "experiment_id": experiment_id,
        "dataset_id": dataset_id,
        "feature_artifact_id": feature_artifact_id,
        "split_id": split_id,
        "seed": int(seed),
        "status": report.status,
        "promotable": report.promotable,
        "diagnostic_only": report.diagnostic_only,
        "folds_evaluated": report.folds_evaluated,
        "oos_mse": report.oos_mse,
        "oos_corr": report.oos_corr,
        "trained_until_ns": str(report.trained_until_ns),
        "model_available_at_ns": str(model_available_at_ns),
        "built_at_utc": built_at_utc,
        "model_digest": report.model_digest,
        "bundle_dir": str(Path(report.bundle_dir)),
        "train_sample_count": len(train_rows),
        "search_trial_count": exp.get("search_trial_count", 1),
    }
    atomic_write_json(Path(report.bundle_dir) / "training_record.json", meta_record)
    return meta_record


def load_model_training_record(store: ResearchWorkspaceStore, model_id: str) -> tuple[ModelBundle, dict[str, Any]]:
    for cand_dir in (store.models_dir / model_id, store.models_dir / "_diagnostic" / model_id):
        if (cand_dir / "bundle.json").is_file():
            bundle = ModelBundle.load(cand_dir)
            rec = json.loads((cand_dir / "training_record.json").read_text(encoding="utf-8")) if (cand_dir / "training_record.json").is_file() else {}
            return bundle, rec
    raise FileNotFoundError(f"Unknown model_id '{model_id}' in {store.models_dir}")


__all__ = [
    "export_features",
    "load_feature_rows_artifact",
    "load_model_training_record",
    "train_model_for_experiment",
]
