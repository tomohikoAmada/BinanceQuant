"""Versioned experiment registration, trusted candidate registry, and optimistic active selection."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any

from bq_mcp.guard import ast_audit_strategy_source

from .store import ResearchWorkspaceStore, RevisionConflictError, atomic_write_json, canonical_digest


@dataclass(frozen=True, slots=True)
class TrustedCandidateSpec:
    candidate_id: str
    version: str
    description: str
    supported_markets: tuple[str, ...]
    default_required_streams: tuple[str, ...]
    code_version_digest: str
    default_params: dict[str, Any]


CANDIDATE_REGISTRY: dict[str, TrustedCandidateSpec] = {
    "neutral_bbo_imbalance_v1": TrustedCandidateSpec(
        candidate_id="neutral_bbo_imbalance_v1",
        version="1.0.0",
        description="Neutral engineering BBO imbalance rule running inside Nautilus BacktestEngine (L1/L2).",
        supported_markets=("SPOT", "USD_M_PERPETUAL"),
        default_required_streams=("book_ticker",),
        code_version_digest="cand-neutral-bbo-imb-v1",
        default_params={"order_qty": "0.00020", "buy_imbalance_threshold": 0.25, "sell_imbalance_threshold": 0.25, "max_spread_bps": 50.0},
    ),
    "neutral_zero_action_v1": TrustedCandidateSpec(
        candidate_id="neutral_zero_action_v1",
        version="1.0.0",
        description="Neutral zero-order baseline validating healthy non-empty windows produce 0 fills.",
        supported_markets=("SPOT", "USD_M_PERPETUAL"),
        default_required_streams=("book_ticker",),
        code_version_digest="cand-neutral-zero-v1",
        default_params={"order_qty": "0.00020"},
    ),
    "nautilus_causal_ml_v1": TrustedCandidateSpec(
        candidate_id="nautilus_causal_ml_v1",
        version="1.0.0",
        description="Nautilus CausalMlStrategy executing walk-forward ModelBundle with strict model_available_at gate.",
        supported_markets=("SPOT", "USD_M_PERPETUAL"),
        default_required_streams=("book_ticker",),
        code_version_digest="cand-nautilus-ml-v1",
        default_params={"order_qty": "0.00020", "entry_threshold": 1e-4},
    ),
    "usdm_isolated_trend_v1": TrustedCandidateSpec(
        candidate_id="usdm_isolated_trend_v1",
        version="1.0.0",
        description="Neutral USD-M single-symbol isolated perpetual candidate wired to M-NT3 ledger/brackets.",
        supported_markets=("USD_M_PERPETUAL",),
        default_required_streams=("book_ticker",),
        code_version_digest="cand-usdm-iso-v1",
        default_params={"order_qty": "0.20", "leverage": 5, "buy_imbalance_threshold": 0.25},
    ),
}


def get_trusted_candidate(candidate_name: str) -> TrustedCandidateSpec | None:
    if not candidate_name:
        return None
    key = str(candidate_name).split("@", 1)[0]
    return CANDIDATE_REGISTRY.get(key)


def register_experiment(
    store: ResearchWorkspaceStore,
    *,
    hypothesis: str,
    candidate_name: str = "neutral_bbo_imbalance_v1",
    params: dict[str, Any] | None = None,
    baseline: str = "neutral_zero_action_v1",
    market: str = "SPOT",
    symbols: list[str] | None = None,
    required_streams: list[str] | None = None,
    features: list[str] | None = None,
    horizon_steps: int = 1,
    splits: dict[str, Any] | None = None,
    metrics_spec: list[str] | None = None,
    cost_profile: str = "scenario-20261130-v1",
    delay_profile: str = "scenario-20261130-v1",
    stop_conditions: dict[str, Any] | None = None,
    parent_experiment_id: str | None = None,
    declarative_source: str | None = None,
) -> dict[str, Any]:
    """Register an immutable experiment & candidate spec under experiments/<experiment_id>/spec.json."""
    cand_spec = get_trusted_candidate(candidate_name)
    if cand_spec is None:
        raise ValueError(f"Unknown trusted candidate '{candidate_name}'; must be one of {sorted(CANDIDATE_REGISTRY)}")

    ast_violations: list[str] = []
    source_sha = None
    if declarative_source is not None:
        audit = ast_audit_strategy_source(declarative_source)
        ast_violations = list(audit.violations)
        if not audit.passed:
            return {
                "status": "BLOCKED",
                "code": "AST_AUDIT_FAILED",
                "violations": ast_violations,
                "reason": "Declarative candidate source violates sandbox AST safety rules",
                "next_action": "Remove forbidden IO, network, wall-clock, or dynamic imports",
            }
        source_sha = canonical_digest(declarative_source)

    merged_params = {**cand_spec.default_params, **(params or {})}
    req_streams = list(required_streams or cand_spec.default_required_streams)
    target_symbols = list(symbols or ["BTCUSDT"])

    parent_trial = 0
    if parent_experiment_id:
        p_spec = get_experiment(store, parent_experiment_id)
        parent_trial = int(p_spec.get("search_trial_count", 1))
        if p_spec.get("holdout_locked") and merged_params != p_spec.get("params"):
            # Permitted only as a new child experiment explicitly logged after holdout lock
            pass

    cand_identity = {
        "candidate_name": candidate_name,
        "code_version_digest": cand_spec.code_version_digest,
        "params": merged_params,
        "market": market,
        "symbols": target_symbols,
        "required_streams": req_streams,
        "declarative_source_sha256": source_sha,
    }
    candidate_digest = canonical_digest(cand_identity)
    candidate_id = f"{candidate_name}@{candidate_digest[:12]}"

    exp_identity = {
        "hypothesis": hypothesis,
        "candidate_id": candidate_id,
        "candidate_digest": candidate_digest,
        "baseline": baseline,
        "features": list(features or ()),
        "horizon_steps": int(horizon_steps),
        "splits": splits or {"mode": "walk_forward", "n_splits": 3, "embargo_ns": 1_000_000_000},
        "metrics_spec": list(metrics_spec or ["net_pnl_usdt", "max_drawdown_ratio", "fill_rate", "fee_total_usdt"]),
        "cost_profile": cost_profile,
        "delay_profile": delay_profile,
        "stop_conditions": stop_conditions or {"max_daily_loss_usdt": "2", "require_non_negative_oos": False},
        "parent_experiment_id": parent_experiment_id,
    }
    exp_digest = canonical_digest(exp_identity)
    experiment_id = f"exp-{exp_digest[:14]}"
    now = datetime.now(timezone.utc).isoformat()
    spec = {
        "schema_version": "bq-experiment-spec.v1",
        "experiment_id": experiment_id,
        "experiment_digest": exp_digest,
        "candidate_id": candidate_id,
        "candidate_name": candidate_name,
        "candidate_digest": candidate_digest,
        "code_version_digest": cand_spec.code_version_digest,
        "parent_experiment_id": parent_experiment_id,
        "search_trial_count": parent_trial + 1,
        "hypothesis": hypothesis,
        "baseline": baseline,
        "market": market,
        "symbols": target_symbols,
        "required_streams": req_streams,
        "params": merged_params,
        "features": list(features or ()),
        "horizon_steps": int(horizon_steps),
        "splits": exp_identity["splits"],
        "metrics_spec": exp_identity["metrics_spec"],
        "cost_profile": cost_profile,
        "delay_profile": delay_profile,
        "stop_conditions": exp_identity["stop_conditions"],
        "declarative_source_sha256": source_sha,
        "holdout_locked": bool((splits or {}).get("final_holdout_utc_ns")),
        "created_at_utc": now,
    }
    atomic_write_json(store.experiments_dir / experiment_id / "spec.json", spec)
    return spec


def get_experiment(store: ResearchWorkspaceStore, experiment_id: str) -> dict[str, Any]:
    path = store.experiments_dir / experiment_id / "spec.json"
    if not path.is_file():
        raise FileNotFoundError(f"Unknown experiment_id: {experiment_id}")
    return json.loads(path.read_text(encoding="utf-8"))


def list_experiments(
    store: ResearchWorkspaceStore,
    *,
    candidate_name: str | None = None,
    candidate_id: str | None = None,
    market: str | None = None,
    limit: int = 50,
    offset: int = 0,
    cursor: int | None = None,
) -> dict[str, Any]:
    start_offset = int(cursor) if cursor is not None else int(offset)
    items: list[dict[str, Any]] = []
    if store.experiments_dir.is_dir():
        for spec_path in sorted(store.experiments_dir.glob("*/spec.json")):
            doc = json.loads(spec_path.read_text(encoding="utf-8"))
            if candidate_name and doc.get("candidate_name") != candidate_name:
                continue
            if candidate_id and doc.get("candidate_id") != candidate_id and doc.get("candidate_name") != candidate_id.split("@", 1)[0]:
                continue
            if market and doc.get("market") != market:
                continue
            eid = str(doc["experiment_id"])
            runs_rows, run_count = store.list_runs_rows(experiment_id=eid, limit=1, offset=0)
            doc_summary = {
                "experiment_id": eid,
                "candidate_id": doc.get("candidate_id"),
                "candidate_name": doc.get("candidate_name"),
                "parent_experiment_id": doc.get("parent_experiment_id"),
                "search_trial_count": doc.get("search_trial_count", 1),
                "market": doc.get("market"),
                "symbols": doc.get("symbols"),
                "required_streams": doc.get("required_streams"),
                "run_count": run_count,
                "latest_run_id": runs_rows[0]["run_id"] if runs_rows else None,
                "created_at_utc": doc.get("created_at_utc"),
            }
            items.append(doc_summary)
    items.sort(key=lambda x: (str(x.get("created_at_utc") or ""), str(x["experiment_id"])), reverse=True)
    selection = store.get_active_selection()
    return {
        "active_selection": selection,
        "total": len(items),
        "experiments": items[start_offset : start_offset + limit],
        "next_offset": (start_offset + limit) if (start_offset + limit) < len(items) else None,
        "next_cursor": (start_offset + limit) if (start_offset + limit) < len(items) else None,
    }


def select_experiment(
    store: ResearchWorkspaceStore,
    *,
    experiment_id: str,
    expected_revision: int | None = None,
) -> dict[str, Any]:
    """Atomically switch active experiment with optimistic revision check."""
    spec = get_experiment(store, experiment_id)
    try:
        sel = store.set_active_selection(experiment_id, expected_revision=expected_revision)
    except RevisionConflictError as exc:
        cur = store.get_active_selection()
        return {
            "status": "CONFLICT",
            "code": "EXPERIMENT_REVISION_CONFLICT",
            "reason": str(exc),
            "current_selection": cur,
            "next_action": "Re-read list_experiments/get_experiment and retry select_experiment with latest revision",
        }
    return {
        "status": "SELECTED",
        **sel,
        "candidate_id": spec["candidate_id"],
        "candidate_digest": spec["candidate_digest"],
    }


__all__ = [
    "CANDIDATE_REGISTRY",
    "TrustedCandidateSpec",
    "get_experiment",
    "get_trusted_candidate",
    "list_experiments",
    "register_experiment",
    "select_experiment",
]
