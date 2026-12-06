"""Native stdio MCP (2025-11-25 / 2024-11-05) server for M-NT4.5 BinanceResearchMCP."""

from __future__ import annotations

import json
import os
from pathlib import Path
import sys
from typing import Any, TextIO

from .backtest_runner import (
    compare_runs,
    get_run,
    list_runs,
    read_artifact,
    run_backtest,
    validate_strategy,
)
from .datasets import DatasetIntegrityError, freeze_dataset, inspect_datasets
from .experiments import (
    get_experiment,
    list_experiments,
    register_experiment,
    select_experiment,
)
from .features_models import export_features, train_model_for_experiment
from .store import (
    JobConflictError,
    ResearchWorkspaceStore,
    RevisionConflictError,
    RunImmutabilityError,
)

SUPPORTED_PROTOCOL_VERSIONS: tuple[str, ...] = ("2025-11-25", "2025-06-18", "2024-11-05")
MAX_RESPONSE_BYTES = 65_536

_BASE_OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "status": {"type": "string"},
        "code": {"type": "string"},
        "reason": {"type": "string"},
        "next_action": {"type": "string"},
    },
    "additionalProperties": True,
}


_CLOCK_PROFILE_SCHEMA: dict[str, Any] = {
    "type": ["object", "string"],
    "description": (
        "Latency profile in nanoseconds: object with keys "
        "{feed_delay_ns, submit_ns, modify_ns, cancel_ns, report_ns} (non-negative integers), "
        "or preset string ('default', 'scenario-20261130-v1', 'recorder_receive_utc_ns', "
        "'strategy_visible', 'zero_latency'). Unknown keys are rejected with UNSUPPORTED_CLOCK_PROFILE."
    ),
    "properties": {
        "feed_delay_ns": {"type": ["integer", "string"], "minimum": 0},
        "submit_ns": {"type": ["integer", "string"], "minimum": 0},
        "modify_ns": {"type": ["integer", "string"], "minimum": 0},
        "cancel_ns": {"type": ["integer", "string"], "minimum": 0},
        "report_ns": {"type": ["integer", "string"], "minimum": 0},
    },
    "additionalProperties": False,
}


def _output_schema(extra_props: dict[str, Any]) -> dict[str, Any]:
    props = dict(_BASE_OUTPUT_SCHEMA["properties"])
    props.update(extra_props)
    return {
        "type": "object",
        "properties": props,
        "additionalProperties": True,
    }


RESEARCH_TOOL_SPECS: list[dict[str, Any]] = [
    {
        "name": "inspect_datasets",
        "description": "Inspect Go Recorder cache, mcp-export, cold partition, or Vision directory with separate denominators and prefetch hints.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source_id": {"type": "string"},
                "market": {"type": "string", "enum": ["SPOT", "USD_M_PERPETUAL"]},
                "symbols": {"type": "array", "items": {"type": "string"}},
                "streams": {"type": "array", "items": {"type": "string"}},
                "start_utc_ns": {"type": ["integer", "string"]},
                "end_utc_ns": {"type": ["integer", "string"]},
                "cursor": {"type": "integer", "minimum": 0},
                "limit": {"type": "integer", "minimum": 1, "maximum": 500},
            },
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "source_kind": {"type": "string"},
                "denominators": {"type": "object"},
                "capabilities": {"type": "object"},
                "chunks_page": {"type": "array", "items": {"type": "object"}},
                "next_cursor": {"type": ["integer", "null"]},
            }
        ),
    },
    {
        "name": "freeze_dataset",
        "description": "Pin an immutable frozen dataset version (SHA verified, explicit clock_policy, gap/quality intervals, dataset_digest).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source_id": {"type": "string"},
                "events": {"type": "array", "items": {"type": "object"}},
                "vision_rows": {"type": "array", "items": {"type": "object"}},
                "revision_id": {"type": "string"},
                "market": {"type": "string", "enum": ["SPOT", "USD_M_PERPETUAL"]},
                "symbols": {"type": "array", "items": {"type": "string"}},
                "streams": {"type": "array", "items": {"type": "string"}},
                "start_utc_ns": {"type": ["integer", "string"]},
                "end_utc_ns": {"type": ["integer", "string"]},
                "warmup_ns": {"type": ["integer", "string"], "minimum": 0},
                "clock_policy": {"type": "string"},
                "dependency_policy": {"type": "string"},
                "require_complete": {"type": "boolean"},
            },
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "dataset_id": {"type": "string"},
                "dataset_digest": {"type": "string"},
                "events_file_sha256": {"type": "string"},
                "events_semantic_sha256": {"type": "string"},
                "event_count": {"type": "integer"},
                "clock_policy": {"type": "string"},
                "artifact_rel_path": {"type": "string"},
            }
        ),
    },
    {
        "name": "register_experiment",
        "description": "Register a versioned experiment and trusted candidate strategy specification (rejects untrusted dynamic code).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "hypothesis": {"type": "string"},
                "candidate_name": {"type": "string"},
                "params": {"type": "object"},
                "baseline": {"type": "string"},
                "market": {"type": "string", "enum": ["SPOT", "USD_M_PERPETUAL"]},
                "symbols": {"type": "array", "items": {"type": "string"}},
                "required_streams": {"type": "array", "items": {"type": "string"}},
                "features": {"type": "array", "items": {"type": "string"}},
                "horizon_steps": {"type": "integer", "minimum": 1},
                "splits": {"type": "object"},
                "metrics_spec": {"type": "array", "items": {"type": "string"}},
                "cost_profile": {"type": "string"},
                "delay_profile": {"type": "string"},
                "stop_conditions": {"type": "object"},
                "parent_experiment_id": {"type": "string"},
                "declarative_source": {"type": "string"},
            },
            "required": ["hypothesis"],
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "experiment_id": {"type": "string"},
                "candidate_id": {"type": "string"},
                "candidate_digest": {"type": "string"},
                "revision_id": {"type": "integer"},
            }
        ),
    },
    {
        "name": "list_experiments",
        "description": "List registered experiments in the local workspace.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "market": {"type": "string"},
                "candidate_id": {"type": "string"},
                "cursor": {"type": "integer", "minimum": 0},
                "limit": {"type": "integer", "minimum": 1, "maximum": 500},
            },
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "experiments": {"type": "array", "items": {"type": "object"}},
                "total": {"type": "integer"},
                "next_cursor": {"type": ["integer", "null"]},
            }
        ),
    },
    {
        "name": "get_experiment",
        "description": "Read a single experiment spec and candidate lineage by experiment_id.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "experiment_id": {"type": "string"},
            },
            "required": ["experiment_id"],
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "experiment_id": {"type": "string"},
                "candidate_id": {"type": "string"},
                "candidate_digest": {"type": "string"},
            }
        ),
    },
    {
        "name": "select_experiment",
        "description": "Set the workspace active experiment selection with optimistic expected_revision check.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "experiment_id": {"type": "string"},
                "expected_revision": {"type": "integer"},
            },
            "required": ["experiment_id"],
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "experiment_id": {"type": "string"},
                "revision": {"type": "integer"},
            }
        ),
    },
    {
        "name": "export_features",
        "description": "Compute strictly as-of causal features from a frozen dataset and persist features.parquet.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "dataset_id": {"type": "string"},
                "feature_spec_id": {"type": "string"},
                "as_of_utc_ns": {"type": ["integer", "string"]},
                "dependency_policy": {"type": "string"},
                "strict_receive_time": {"type": "boolean"},
            },
            "required": ["dataset_id"],
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "feature_artifact_id": {"type": "string"},
                "dataset_digest": {"type": "string"},
                "row_count": {"type": "integer"},
                "artifact_rel_path": {"type": "string"},
            }
        ),
    },
    {
        "name": "train_model",
        "description": "Train a Purged+Embargoed Walk-Forward ModelBundle with explicit built_at_utc and model_available_at_ns.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "experiment_id": {"type": "string"},
                "dataset_id": {"type": "string"},
                "feature_artifact_id": {"type": "string"},
                "split_id": {"type": "string"},
                "seed": {"type": "integer"},
                "train_build_delay_ns": {"type": ["integer", "string"], "minimum": 0},
                "n_splits": {"type": "integer", "minimum": 1},
                "embargo_ns": {"type": ["integer", "string"], "minimum": 1},
                "model_id": {"type": "string"},
            },
            "required": ["experiment_id", "dataset_id"],
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "model_id": {"type": "string"},
                "promotable": {"type": "boolean"},
                "folds_evaluated": {"type": "integer"},
                "trained_until_ns": {"type": "string"},
                "model_available_at_ns": {"type": "string"},
                "model_digest": {"type": "string"},
            }
        ),
    },
    {
        "name": "validate_strategy",
        "description": "Run AST audit, stream capability parity, model check, shared-engine prefix-at-T causality, GAP gate, late-reference, symbol-swap, and positive-control checks.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "candidate_id": {"type": "string"},
                "dataset_id": {"type": "string"},
                "experiment_id": {"type": "string"},
                "model_id": {"type": "string"},
                "capability_profile": {"type": "string"},
                "split_index": {"type": "integer"},
                "declarative_source": {"type": "string"},
                "clock_profile": _CLOCK_PROFILE_SCHEMA,
                "cost_profile": {"type": ["object", "string"]},
                "fill_profile": {"type": ["object", "string"]},
                "initial_state": {"type": "object"},
                "as_of_utc_ns": {"type": ["integer", "string"]},
                "seed": {"type": "integer"},
            },
            "required": ["dataset_id"],
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "validation_id": {"type": "string"},
                "checks": {"type": "object"},
                "candidate_id": {"type": "string"},
                "dataset_id": {"type": "string"},
            }
        ),
    },
    {
        "name": "run_backtest",
        "description": "Execute a Nautilus BacktestEngine run with explicit latency, fee, accounting, and Parquet artifacts.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "dataset_id": {"type": "string"},
                "experiment_id": {"type": "string"},
                "candidate_id": {"type": "string"},
                "model_id": {"type": "string"},
                "engine_lock": {"type": "string"},
                "clock_profile": _CLOCK_PROFILE_SCHEMA,
                "cost_profile": {"type": ["object", "string"]},
                "fill_profile": {"type": ["object", "string"]},
                "initial_state": {"type": "object"},
                "seed": {"type": "integer"},
                "request_key": {"type": "string"},
                "as_of_utc_ns": {"type": ["integer", "string"]},
                "allow_holdout": {"type": "boolean"},
                "holdout_actor": {"type": "string"},
                "sensitivity_sweep": {"type": "boolean"},
                "background": {"type": "boolean"},
            },
            "required": ["dataset_id"],
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "run_id": {"type": "string"},
                "job_id": {"type": "string"},
                "engine": {"type": "string"},
                "semantic_run_digest": {"type": "string"},
                "metrics": {"type": "object"},
            }
        ),
    },
    {
        "name": "get_job",
        "description": "Inspect asynchronous or idempotent research job status, progress, and resulting run_id.",
        "inputSchema": {
            "type": "object",
            "properties": {"job_id": {"type": "string"}},
            "required": ["job_id"],
            "additionalProperties": False,
        },
        "outputSchema": _output_schema({"job_id": {"type": "string"}, "stage": {"type": "string"}}),
    },
    {
        "name": "cancel_job",
        "description": "Request cancellation of a queued or running research job.",
        "inputSchema": {
            "type": "object",
            "properties": {"job_id": {"type": "string"}},
            "required": ["job_id"],
            "additionalProperties": False,
        },
        "outputSchema": _output_schema({"job_id": {"type": "string"}, "cancel_requested": {"type": "boolean"}}),
    },
    {
        "name": "list_runs",
        "description": "List recorded backtest runs with optional filtering by experiment, candidate, market, symbol, or status.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "experiment_id": {"type": "string"},
                "candidate_id": {"type": "string"},
                "market": {"type": "string"},
                "symbol": {"type": "string"},
                "status": {"type": "string"},
                "cursor": {"type": "integer", "minimum": 0},
                "limit": {"type": "integer", "minimum": 1, "maximum": 500},
            },
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "runs": {"type": "array", "items": {"type": "object"}},
                "total": {"type": "integer"},
                "next_cursor": {"type": ["integer", "null"]},
            }
        ),
    },
    {
        "name": "get_run",
        "description": "Fetch full manifest, metrics, and evidence labels for a specific run_id (supports legacy fallback).",
        "inputSchema": {
            "type": "object",
            "properties": {"run_id": {"type": "string"}},
            "required": ["run_id"],
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "run_id": {"type": "string"},
                "engine": {"type": "string"},
                "semantic_run_digest": {"type": "string"},
                "metrics": {"type": "object"},
            }
        ),
    },
    {
        "name": "compare_runs",
        "description": "Compare two or more backtest runs across manifests, configuration compatibility, and metric deltas.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "run_ids": {"type": "array", "items": {"type": "string"}, "minItems": 2},
            },
            "required": ["run_ids"],
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "all_strictly_comparable": {"type": "boolean"},
                "manifest_diffs": {"type": "array", "items": {"type": "object"}},
                "comparisons": {"type": "array", "items": {"type": "object"}},
            }
        ),
    },
    {
        "name": "read_artifact",
        "description": "Read paginated JSON or Parquet artifacts within the registered workspace under strict byte caps.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "artifact_id": {"type": "string"},
                "run_id": {"type": "string"},
                "kind": {"type": "string"},
                "cursor": {"type": "integer", "minimum": 0},
                "limit": {"type": "integer", "minimum": 1, "maximum": 500},
                "max_bytes": {"type": "integer", "minimum": 1024, "maximum": 60000},
            },
            "additionalProperties": False,
        },
        "outputSchema": _output_schema(
            {
                "format": {"type": "string"},
                "next_cursor": {"type": ["integer", "null"]},
                "rows": {"type": "array", "items": {"type": "object"}},
            }
        ),
    },
]

_TOOL_INDEX = {spec["name"]: spec for spec in RESEARCH_TOOL_SPECS}


class InvalidParamsError(ValueError):
    """Raised when MCP JSON-RPC tool arguments violate inputSchema."""


def _cap_json_bytes(obj: dict[str, Any], max_bytes: int = MAX_RESPONSE_BYTES) -> dict[str, Any]:
    encoded = json.dumps(obj, separators=(",", ":"), sort_keys=True).encode("utf-8")
    if len(encoded) < max_bytes:
        return obj
    trimmed = dict(obj)
    trimmed["truncated"] = True
    for k, v in list(trimmed.items()):
        if isinstance(v, list):
            lo, hi = 0, len(v)
            while lo < hi:
                mid = (lo + hi + 1) // 2
                trimmed[k] = v[:mid]
                if len(json.dumps(trimmed, separators=(",", ":"), sort_keys=True).encode("utf-8")) < max_bytes:
                    lo = mid
                else:
                    hi = mid - 1
            trimmed[k] = v[:lo]
            trimmed[f"{k}_total_count"] = len(v)
            if len(json.dumps(trimmed, separators=(",", ":"), sort_keys=True).encode("utf-8")) < max_bytes:
                return trimmed
    return {
        "status": trimmed.get("status", "OK"),
        "truncated": True,
        "summary": json.dumps(trimmed, default=str)[: max_bytes - 256],
    }


def _opt_int(val: Any, name: str) -> int | None:
    if val is None:
        return None
    if isinstance(val, bool):
        raise InvalidParamsError(f"Parameter '{name}' must be an integer, got boolean")
    try:
        return int(val)
    except (TypeError, ValueError) as exc:
        raise InvalidParamsError(f"Parameter '{name}' must be an integer: {exc}") from exc


def _validate_args_against_schema(tool_name: str, args: Any) -> dict[str, Any]:
    spec = _TOOL_INDEX.get(tool_name)
    if spec is None:
        raise KeyError(tool_name)
    if args is None:
        args_dict: dict[str, Any] = {}
    elif isinstance(args, dict):
        args_dict = dict(args)
    else:
        raise InvalidParamsError(f"Tool arguments for '{tool_name}' must be a JSON object")

    schema = spec["inputSchema"]
    allowed_keys = set(schema.get("properties", {}).keys())
    unknown = sorted(set(args_dict.keys()) - allowed_keys)
    if unknown and schema.get("additionalProperties") is False:
        raise InvalidParamsError(f"Unknown parameter(s) for '{tool_name}': {unknown}")
    for req in schema.get("required", ()):
        if req not in args_dict or args_dict[req] is None:
            raise InvalidParamsError(f"Missing required parameter '{req}' for '{tool_name}'")
    return args_dict


class BinanceResearchMCP:
    """16-tool M-NT4.5 MCP Server supporting JSON-RPC stdio (2025-11-25 & 2024-11-05) and direct calls."""

    def __init__(
        self,
        workspace_root: str | Path | None = None,
        *,
        data_root: str | Path | None = None,
    ) -> None:
        ws = workspace_root or os.environ.get("BINANCE_RESEARCH_WORKSPACE") or os.getcwd()
        dr = data_root or os.environ.get("BINANCE_MCP_DATA_DIR")
        self.store = ResearchWorkspaceStore(Path(ws), data_root=Path(dr) if dr else None)
        self.negotiated_protocol_version: str = SUPPORTED_PROTOCOL_VERSIONS[0]

    def close(self) -> None:
        self.store.close()

    def __enter__(self) -> "BinanceResearchMCP":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def list_tools(self) -> list[dict[str, Any]]:
        return list(RESEARCH_TOOL_SPECS)

    def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        args = _validate_args_against_schema(name, arguments)

        try:
            if name == "inspect_datasets":
                res = inspect_datasets(
                    self.store,
                    source_id=args.get("source_id"),
                    market=args.get("market"),
                    symbols=args.get("symbols"),
                    streams=args.get("streams"),
                    start_utc_ns=_opt_int(args.get("start_utc_ns"), "start_utc_ns"),
                    end_utc_ns=_opt_int(args.get("end_utc_ns"), "end_utc_ns"),
                    cursor=int(args.get("cursor", 0)),
                    limit=int(args.get("limit", 50)),
                )
            elif name == "freeze_dataset":
                res = freeze_dataset(
                    self.store,
                    source_id=args.get("source_id"),
                    events=args.get("events"),
                    vision_rows=args.get("vision_rows"),
                    revision_id=args.get("revision_id"),
                    market=str(args.get("market", "SPOT")),
                    symbols=args.get("symbols"),
                    streams=args.get("streams"),
                    start_utc_ns=_opt_int(args.get("start_utc_ns"), "start_utc_ns"),
                    end_utc_ns=_opt_int(args.get("end_utc_ns"), "end_utc_ns"),
                    warmup_ns=_opt_int(args.get("warmup_ns"), "warmup_ns") or 0,
                    clock_policy=str(args.get("clock_policy", "recorder_receive_utc_ns")),
                    dependency_policy=str(args.get("dependency_policy", "strict_no_gap")),
                    require_complete=bool(args.get("require_complete", False)),
                )
            elif name == "register_experiment":
                res = register_experiment(
                    self.store,
                    hypothesis=str(args["hypothesis"]),
                    candidate_name=str(args.get("candidate_name", "neutral_bbo_imbalance_v1")),
                    params=args.get("params"),
                    baseline=str(args.get("baseline", "neutral_zero_action_v1")),
                    market=str(args.get("market", "SPOT")),
                    symbols=args.get("symbols"),
                    required_streams=args.get("required_streams"),
                    features=args.get("features"),
                    horizon_steps=int(args.get("horizon_steps", 1)),
                    splits=args.get("splits"),
                    metrics_spec=args.get("metrics_spec"),
                    cost_profile=str(args.get("cost_profile", "scenario-20261130-v1")),
                    delay_profile=str(args.get("delay_profile", "scenario-20261130-v1")),
                    stop_conditions=args.get("stop_conditions"),
                    parent_experiment_id=args.get("parent_experiment_id"),
                    declarative_source=args.get("declarative_source"),
                )
            elif name == "list_experiments":
                res = list_experiments(
                    self.store,
                    market=args.get("market"),
                    candidate_id=args.get("candidate_id"),
                    cursor=int(args.get("cursor", 0)),
                    limit=int(args.get("limit", 50)),
                )
            elif name == "get_experiment":
                res = get_experiment(self.store, str(args["experiment_id"]))
            elif name == "select_experiment":
                res = select_experiment(
                    self.store,
                    experiment_id=str(args["experiment_id"]),
                    expected_revision=_opt_int(args.get("expected_revision"), "expected_revision"),
                )
            elif name == "export_features":
                res = export_features(
                    self.store,
                    dataset_id=str(args["dataset_id"]),
                    feature_spec_id=str(args.get("feature_spec_id", "microstructure_v1")),
                    as_of_utc_ns=_opt_int(args.get("as_of_utc_ns"), "as_of_utc_ns"),
                    dependency_policy=str(args.get("dependency_policy", "strict_no_gap")),
                    strict_receive_time=bool(args.get("strict_receive_time", False)),
                )
            elif name == "train_model":
                res = train_model_for_experiment(
                    self.store,
                    experiment_id=str(args["experiment_id"]),
                    dataset_id=str(args["dataset_id"]),
                    feature_artifact_id=args.get("feature_artifact_id"),
                    split_id=str(args.get("split_id", "wf_default")),
                    seed=int(args.get("seed", 42)),
                    train_build_delay_ns=_opt_int(args.get("train_build_delay_ns"), "train_build_delay_ns") or 0,
                    n_splits=_opt_int(args.get("n_splits"), "n_splits"),
                    embargo_ns=_opt_int(args.get("embargo_ns"), "embargo_ns"),
                    model_id=args.get("model_id"),
                )
            elif name == "validate_strategy":
                res = validate_strategy(
                    self.store,
                    candidate_id=args.get("candidate_id"),
                    dataset_id=args.get("dataset_id"),
                    experiment_id=args.get("experiment_id"),
                    model_id=args.get("model_id"),
                    capability_profile=args.get("capability_profile"),
                    split_index=_opt_int(args.get("split_index"), "split_index"),
                    declarative_source=args.get("declarative_source"),
                    clock_profile=args.get("clock_profile"),
                    cost_profile=args.get("cost_profile", "scenario-20261130-v1"),
                    fill_profile=args.get("fill_profile"),
                    initial_state=args.get("initial_state"),
                    as_of_utc_ns=_opt_int(args.get("as_of_utc_ns"), "as_of_utc_ns"),
                    seed=int(args.get("seed", 42)),
                )
            elif name == "run_backtest":
                if bool(args.get("background", False)):
                    import subprocess as _sp
                    import sys as _sys

                    req_payload = {k: v for k, v in args.items() if k != "background"}
                    job, reused = self.store.create_or_reuse_job(
                        tool_name="run_backtest",
                        request_payload=req_payload,
                        request_key=args.get("request_key"),
                    )
                    if not reused and job["status"] == "queued":
                        self.store.update_job(job["job_id"], status="running", stage="worker_spawned")
                        worker_code = "\n".join(
                            [
                                "import json, sys",
                                "from pathlib import Path",
                                "from bq_research.store import ResearchWorkspaceStore",
                                "from bq_research.backtest_runner import run_backtest",
                                "ws, jid, payload = Path(sys.argv[1]), sys.argv[2], json.loads(sys.argv[3])",
                                "if payload.get('as_of_utc_ns') is not None:",
                                "    payload['as_of_utc_ns'] = int(payload['as_of_utc_ns'])",
                                "st = ResearchWorkspaceStore(ws)",
                                "try:",
                                "    if st.is_cancel_requested(jid):",
                                "        st.mark_job_canceled(jid)",
                                "        sys.exit(0)",
                                "    out = run_backtest(st, **payload)",
                                "    if st.is_cancel_requested(jid):",
                                "        st.mark_job_canceled(jid, stage='canceled_before_commit')",
                                "        sys.exit(0)",
                                "    if out.get('status') in ('PASSED', 'COMPLETED', 'OK'):",
                                "        st.update_job(jid, status='succeeded', stage='completed', result_run_id=out.get('run_id'))",
                                "    else:",
                                "        st.update_job(jid, status='failed', stage='blocked_or_failed', error_code=str(out.get('code') or out.get('status')), error_message=str(out.get('reason') or out.get('error') or out.get('message') or ''))",
                                "except Exception as exc:",
                                "    st.update_job(jid, status='failed', stage='worker_error', error_code=type(exc).__name__, error_message=str(exc))",
                                "finally:",
                                "    st.close()",
                            ]
                        )
                        stderr_log = self.store.jobs_dir / job["job_id"] / "worker.stderr.log"
                        stderr_log.parent.mkdir(parents=True, exist_ok=True)
                        with stderr_log.open("wb") as err_fh:
                            _sp.Popen(
                                [_sys.executable, "-c", worker_code, str(self.store.workspace_root), job["job_id"], json.dumps(req_payload)],
                                stdout=_sp.DEVNULL,
                                stderr=err_fh,
                            )
                    res = {
                        "status": "QUEUED" if not reused else str(job["status"]).upper(),
                        "background": True,
                        "reused": reused,
                        "job_id": job["job_id"],
                        "job": self.store.get_job(job["job_id"]),
                    }
                else:
                    res = run_backtest(
                        self.store,
                        dataset_id=args.get("dataset_id"),
                        experiment_id=args.get("experiment_id"),
                        candidate_id=args.get("candidate_id"),
                        model_id=args.get("model_id"),
                        engine_lock=str(args.get("engine_lock", "nautilus")),
                        clock_profile=args.get("clock_profile"),
                        cost_profile=args.get("cost_profile", "scenario-20261130-v1"),
                        fill_profile=args.get("fill_profile"),
                        initial_state=args.get("initial_state"),
                        seed=int(args.get("seed", 42)),
                        request_key=args.get("request_key"),
                        as_of_utc_ns=_opt_int(args.get("as_of_utc_ns"), "as_of_utc_ns"),
                        allow_holdout=bool(args.get("allow_holdout", False)),
                        holdout_actor=str(args.get("holdout_actor", "research_mcp")),
                        sensitivity_sweep=bool(args.get("sensitivity_sweep", False)),
                    )
            elif name == "get_job":
                res = self.store.get_job(str(args["job_id"]))
                res.setdefault("status", "OK")
            elif name == "cancel_job":
                res = self.store.cancel_job(str(args["job_id"]))
            elif name == "list_runs":
                res = list_runs(
                    self.store,
                    experiment_id=args.get("experiment_id"),
                    candidate_id=args.get("candidate_id"),
                    market=args.get("market"),
                    symbol=args.get("symbol"),
                    status=args.get("status"),
                    cursor=int(args.get("cursor", 0)),
                    limit=int(args.get("limit", 50)),
                )
            elif name == "get_run":
                res = get_run(self.store, str(args["run_id"]))
            elif name == "compare_runs":
                run_ids = args["run_ids"]
                if not isinstance(run_ids, list) or len(run_ids) < 2:
                    raise InvalidParamsError("run_ids must contain at least 2 run_id strings")
                res = compare_runs(self.store, run_ids=[str(r) for r in run_ids])
            elif name == "read_artifact":
                res = read_artifact(
                    self.store,
                    artifact_id=args.get("artifact_id"),
                    run_id=args.get("run_id"),
                    kind=str(args.get("kind", "fills")),
                    cursor=int(args.get("cursor", 0)),
                    limit=int(args.get("limit", 50)),
                    max_bytes=int(args.get("max_bytes", 48_000)),
                )
            else:
                raise KeyError(name)
        except RevisionConflictError as exc:
            res = {
                "status": "CONFLICT",
                "code": "REVISION_CONFLICT",
                "reason": str(exc),
                "next_action": "Fetch current revision via select/get and retry with matching expected_revision",
            }
        except JobConflictError as exc:
            res = {
                "status": "CONFLICT",
                "code": "JOB_REQUEST_CONFLICT",
                "reason": str(exc),
                "next_action": "Use a distinct request_key for a different payload",
            }
        except (FileNotFoundError, KeyError) as exc:
            res = {
                "status": "BLOCKED",
                "code": "NOT_FOUND",
                "reason": str(exc),
                "next_action": "Verify dataset_id/experiment_id/model_id/run_id/job_id",
            }
        except DatasetIntegrityError as exc:
            res = {
                "status": "BLOCKED",
                "code": "FROZEN_DATASET_TAMPERED",
                "reason": str(exc),
                "next_action": "Re-freeze immutable dataset from verified raw source",
            }
        except RunImmutabilityError as exc:
            res = {
                "status": "CONFLICT",
                "code": "RUN_IMMUTABILITY_CONFLICT",
                "reason": str(exc),
                "next_action": "Retry execution to allocate a fresh immutable attempt",
            }
        except ValueError as exc:
            res = {
                "status": "BLOCKED",
                "code": "VALIDATION_ERROR",
                "reason": str(exc),
                "next_action": "Inspect parameters and retry",
            }

        res.setdefault("status", "OK")
        return _cap_json_bytes(res)

    def handle_jsonrpc(self, request: dict[str, Any]) -> dict[str, Any] | None:
        """Process one JSON-RPC 2.0 request or notification; return None for notifications."""
        req_id = request.get("id")
        method = str(request.get("method", ""))
        params = request.get("params") or {}

        if req_id is None and method.startswith("notifications/"):
            return None

        if method == "initialize":
            client_proto = str(params.get("protocolVersion", SUPPORTED_PROTOCOL_VERSIONS[0]))
            if client_proto in SUPPORTED_PROTOCOL_VERSIONS:
                chosen = client_proto
            else:
                chosen = SUPPORTED_PROTOCOL_VERSIONS[0]
            self.negotiated_protocol_version = chosen
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": chosen,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {"name": "BinanceResearchMCP", "version": "0.4.5"},
                    "instructions": (
                        "Zero-credential quantitative research and Nautilus backtesting MCP. "
                        "Freeze datasets before training or backtesting, check validate_strategy first, "
                        "and respect INSUFFICIENT_COVERAGE vs zero-trade healthy runs."
                    ),
                },
            }

        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}

        if method == "tools/list":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"tools": RESEARCH_TOOL_SPECS},
            }

        if method == "tools/call":
            if not isinstance(params, dict) or not params.get("name"):
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": "Invalid tools/call params: 'name' is required"},
                }
            tool_name = str(params["name"])
            if tool_name not in _TOOL_INDEX:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32601, "message": f"Unknown tool: {tool_name}"},
                }
            try:
                out = self.call_tool(tool_name, params.get("arguments"))
            except InvalidParamsError as exc:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": str(exc)},
                }
            except Exception as exc:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32603, "message": f"Internal error: {exc}"},
                }
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(out, separators=(",", ":"), sort_keys=True)}],
                    "structuredContent": out,
                    "isError": False,
                },
            }

        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }

    def export_capability_manifest(self) -> dict[str, Any]:
        """Export declarative UI/workbench capability manifest (for M-NT4.6 integration)."""
        from .experiments import CANDIDATE_REGISTRY
        from .store import canonical_digest

        return {
            "schema_version": "bq-research-capabilities.v1",
            "server_name": "BinanceResearchMCP",
            "server_version": "0.4.5",
            "supported_protocol_versions": list(SUPPORTED_PROTOCOL_VERSIONS),
            "tools_digest": canonical_digest(RESEARCH_TOOL_SPECS),
            "tools": [{"name": t["name"], "description": t["description"], "inputSchema": t["inputSchema"], "outputSchema": t["outputSchema"]} for t in RESEARCH_TOOL_SPECS],
            "trusted_candidates": sorted(CANDIDATE_REGISTRY.keys()),
            "supported_markets": ["SPOT", "USD_M_PERPETUAL"],
            "engine_lock": "nautilus",
        }

    def serve_stdio(self, stdin: TextIO | None = None, stdout: TextIO | None = None) -> None:
        in_stream = stdin or sys.stdin
        out_stream = stdout or sys.stdout
        for raw_line in in_stream:
            line = raw_line.strip()
            if not line:
                continue
            try:
                req = json.loads(line)
                resp = self.handle_jsonrpc(req)
            except json.JSONDecodeError as exc:
                resp = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": f"Parse error: {exc}"}}
            if resp is not None:
                out_stream.write(json.dumps(resp, separators=(",", ":")) + "\n")
                out_stream.flush()


__all__ = [
    "BinanceResearchMCP",
    "InvalidParamsError",
    "MAX_RESPONSE_BYTES",
    "RESEARCH_TOOL_SPECS",
    "SUPPORTED_PROTOCOL_VERSIONS",
]
