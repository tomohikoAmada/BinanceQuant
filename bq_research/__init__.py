"""M-NT4.5 BinanceResearchMCP: versioned datasets, causal ML, validation, and Nautilus backtest orchestration."""

from .backtest_runner import (
    compare_runs,
    get_run,
    list_runs,
    load_scenario_profile,
    read_artifact,
    run_backtest,
    validate_strategy,
)
from .clocks import ResolvedEventClock, event_visible_ns, resolve_event_clock
from .datasets import DatasetIntegrityError, freeze_dataset, inspect_datasets, load_frozen_dataset
from .experiments import (
    CANDIDATE_REGISTRY,
    get_experiment,
    list_experiments,
    register_experiment,
    select_experiment,
)
from .features_models import (
    export_features,
    load_feature_rows_artifact,
    load_model_training_record,
    train_model_for_experiment,
)
from .mcp_server import BinanceResearchMCP, InvalidParamsError, RESEARCH_TOOL_SPECS
from .store import (
    JobConflictError,
    ResearchWorkspaceStore,
    RevisionConflictError,
    RunImmutabilityError,
    canonical_digest,
)
from .valuation import compute_independent_valuation

__all__ = [
    "BinanceResearchMCP",
    "CANDIDATE_REGISTRY",
    "DatasetIntegrityError",
    "InvalidParamsError",
    "JobConflictError",
    "RESEARCH_TOOL_SPECS",
    "ResearchWorkspaceStore",
    "ResolvedEventClock",
    "RevisionConflictError",
    "RunImmutabilityError",
    "canonical_digest",
    "compare_runs",
    "compute_independent_valuation",
    "event_visible_ns",
    "export_features",
    "freeze_dataset",
    "get_experiment",
    "get_run",
    "inspect_datasets",
    "list_experiments",
    "list_runs",
    "load_feature_rows_artifact",
    "load_frozen_dataset",
    "load_model_training_record",
    "load_scenario_profile",
    "read_artifact",
    "register_experiment",
    "resolve_event_clock",
    "run_backtest",
    "select_experiment",
    "train_model_for_experiment",
    "validate_strategy",
]
