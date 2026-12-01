"""Workspace layout, SQLite index, atomic publishing, and idempotent job state for M-NT4.5."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import time
from typing import Any
from uuid import uuid4


def canonical_digest(obj: Any) -> str:
    """Compute stable SHA-256 hex digest over normalized JSON content."""
    encoded = json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".tmp_{path.name}_{uuid4().hex[:8]}"
    tmp.write_bytes(data)
    tmp.replace(path)


def atomic_write_json(path: Path, payload: Any) -> str:
    raw = (json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n").encode("utf-8")
    atomic_write_bytes(path, raw)
    return hashlib.sha256(raw).hexdigest()


@dataclass(frozen=True, slots=True)
class WorkspaceRoots:
    workspace_root: Path
    data_root: Path
    experiments_root: Path


class JobConflictError(ValueError):
    """Raised when the same idempotency request_key is reused with different semantic inputs."""


class RevisionConflictError(ValueError):
    """Raised when optimistic active-selection revision does not match current workspace revision."""


class RunImmutabilityError(ValueError):
    """Raised when attempting to overwrite an already published immutable run directory or index row."""


class ResearchWorkspaceStore:
    """Self-contained portable research workspace managing datasets, experiments, jobs, and runs."""

    def __init__(self, workspace_root: Path, *, data_root: Path | None = None) -> None:
        self.workspace_root = Path(workspace_root).resolve()
        self.workspace_root.mkdir(parents=True, exist_ok=True)
        self.config_path = self.workspace_root / "workspace.json"
        if self.config_path.is_file():
            cfg = json.loads(self.config_path.read_text(encoding="utf-8"))
            rel_data = cfg.get("data_root_rel")
            rel_exp = cfg.get("experiments_root_rel")
            resolved_data = (
                (self.workspace_root / rel_data).resolve()
                if rel_data
                else Path(str(data_root or cfg.get("data_root") or (self.workspace_root / "data"))).resolve()
            )
            if data_root is not None:
                resolved_data = Path(data_root).resolve()
            resolved_exp = (self.workspace_root / rel_exp).resolve() if rel_exp else (self.workspace_root / "research")
        else:
            resolved_data = Path(data_root).resolve() if data_root is not None else (self.workspace_root / "data")
            resolved_exp = self.workspace_root / "research"

        resolved_data.mkdir(parents=True, exist_ok=True)
        resolved_exp.mkdir(parents=True, exist_ok=True)
        self.data_root = resolved_data
        self.experiments_root = resolved_exp
        self.datasets_dir = self.experiments_root / "datasets"
        self.experiments_dir = self.experiments_root / "experiments"
        self.features_dir = self.experiments_root / "features"
        self.models_dir = self.experiments_root / "models"
        self.runs_dir = self.experiments_root / "runs"
        self.jobs_dir = self.experiments_root / "jobs"
        self.validations_dir = self.experiments_root / "validations"
        for d in (
            self.datasets_dir,
            self.experiments_dir,
            self.features_dir,
            self.models_dir,
            self.runs_dir,
            self.jobs_dir,
            self.validations_dir,
        ):
            d.mkdir(parents=True, exist_ok=True)

        self._write_workspace_json()
        self.db_path = self.experiments_root / "research.sqlite3"
        self._conn = sqlite3.connect(str(self.db_path), isolation_level=None, timeout=30.0)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _write_workspace_json(self) -> None:
        try:
            data_rel: str | None = str(self.data_root.relative_to(self.workspace_root))
        except ValueError:
            data_rel = None
        try:
            exp_rel: str | None = str(self.experiments_root.relative_to(self.workspace_root))
        except ValueError:
            exp_rel = None
        payload = {
            "schema_version": "bq-research-workspace.v1",
            "data_root_rel": data_rel,
            "data_root": str(self.data_root) if data_rel is None else None,
            "experiments_root_rel": exp_rel,
            "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        if not self.config_path.is_file():
            atomic_write_json(self.config_path, payload)

    def _init_schema(self) -> None:
        c = self._conn
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA synchronous=FULL")
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS workspace_selection (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                active_experiment_id TEXT,
                revision INTEGER NOT NULL DEFAULT 0,
                updated_at_utc TEXT NOT NULL
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                job_id TEXT PRIMARY KEY,
                tool_name TEXT NOT NULL,
                request_key TEXT UNIQUE,
                semantic_request_digest TEXT NOT NULL,
                status TEXT NOT NULL,
                stage TEXT NOT NULL,
                rows_in INTEGER NOT NULL DEFAULT 0,
                rows_processed INTEGER NOT NULL DEFAULT 0,
                result_run_id TEXT,
                artifact_rel_path TEXT,
                error_code TEXT,
                error_message TEXT,
                cancel_requested INTEGER NOT NULL DEFAULT 0,
                created_at_utc TEXT NOT NULL,
                updated_at_utc TEXT NOT NULL
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS runs_index (
                run_id TEXT PRIMARY KEY,
                experiment_id TEXT,
                candidate_id TEXT,
                dataset_id TEXT,
                market TEXT,
                symbol TEXT,
                status TEXT NOT NULL,
                engine TEXT NOT NULL,
                semantic_run_digest TEXT NOT NULL,
                manifest_rel_path TEXT NOT NULL,
                created_at_utc TEXT NOT NULL
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS holdout_access_log (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                experiment_id TEXT NOT NULL,
                actor TEXT NOT NULL,
                action TEXT NOT NULL,
                accessed_at_utc TEXT NOT NULL
            )
            """
        )
        row = c.execute("SELECT 1 FROM workspace_selection WHERE id = 1").fetchone()
        if row is None:
            c.execute(
                "INSERT INTO workspace_selection (id, active_experiment_id, revision, updated_at_utc) VALUES (1, NULL, 0, ?)",
                (datetime.now(timezone.utc).isoformat(),),
            )

    def close(self) -> None:
        self._conn.close()

    def get_active_selection(self) -> dict[str, Any]:
        row = self._conn.execute("SELECT * FROM workspace_selection WHERE id = 1").fetchone()
        assert row is not None
        return {
            "active_experiment_id": row["active_experiment_id"],
            "revision": int(row["revision"]),
            "updated_at_utc": row["updated_at_utc"],
        }

    def set_active_selection(self, experiment_id: str, *, expected_revision: int | None = None) -> dict[str, Any]:
        now = datetime.now(timezone.utc).isoformat()
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            row = c.execute("SELECT * FROM workspace_selection WHERE id = 1").fetchone()
            assert row is not None
            cur_rev = int(row["revision"])
            if expected_revision is not None and int(expected_revision) != cur_rev:
                c.execute("ROLLBACK")
                raise RevisionConflictError(
                    f"Active selection revision conflict: expected {expected_revision}, actual {cur_rev}"
                )
            new_rev = cur_rev + 1
            c.execute(
                "UPDATE workspace_selection SET active_experiment_id = ?, revision = ?, updated_at_utc = ? WHERE id = 1",
                (experiment_id, new_rev, now),
            )
            c.execute("COMMIT")
            return {"active_experiment_id": experiment_id, "revision": new_rev, "updated_at_utc": now}
        except Exception:
            try:
                c.execute("ROLLBACK")
            except sqlite3.OperationalError:
                pass
            raise

    def record_holdout_access(self, experiment_id: str, *, actor: str, action: str) -> None:
        self._conn.execute(
            "INSERT INTO holdout_access_log (experiment_id, actor, action, accessed_at_utc) VALUES (?, ?, ?, ?)",
            (experiment_id, actor, action, datetime.now(timezone.utc).isoformat()),
        )

    def create_or_reuse_job(
        self,
        *,
        tool_name: str,
        request_payload: Any,
        request_key: str | None = None,
    ) -> tuple[dict[str, Any], bool]:
        """Create a new job or return existing idempotent job; raises JobConflictError on mutated inputs."""
        req_digest = canonical_digest({"tool": tool_name, "payload": request_payload})
        now = datetime.now(timezone.utc).isoformat()
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            if request_key:
                row = c.execute("SELECT * FROM jobs WHERE request_key = ?", (request_key,)).fetchone()
                if row is not None:
                    c.execute("COMMIT")
                    if str(row["semantic_request_digest"]) != req_digest:
                        raise JobConflictError(
                            f"request_key '{request_key}' reused with different semantic inputs "
                            f"({row['semantic_request_digest']} != {req_digest})"
                        )
                    return dict(row), True

            job_id = f"job-{req_digest[:12]}-{uuid4().hex[:6]}"
            c.execute(
                """
                INSERT INTO jobs (
                    job_id, tool_name, request_key, semantic_request_digest, status, stage,
                    rows_in, rows_processed, created_at_utc, updated_at_utc
                ) VALUES (?, ?, ?, ?, 'queued', 'initialized', 0, 0, ?, ?)
                """,
                (job_id, tool_name, request_key, req_digest, now, now),
            )
            job = dict(c.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone())
            c.execute("COMMIT")
        except Exception:
            try:
                c.execute("ROLLBACK")
            except sqlite3.OperationalError:
                pass
            raise
        atomic_write_json(self.jobs_dir / job_id / "state.json", job)
        return job, False

    def update_job(
        self,
        job_id: str,
        *,
        status: str | None = None,
        stage: str | None = None,
        rows_in: int | None = None,
        rows_processed: int | None = None,
        result_run_id: str | None = None,
        artifact_rel_path: str | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> dict[str, Any]:
        row = self._conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        if row is None:
            raise KeyError(f"Unknown job_id: {job_id}")
        cur = dict(row)
        # Terminal states are immutable: a late response MUST NOT overwrite succeeded/failed/canceled.
        if cur["status"] in ("succeeded", "failed", "canceled"):
            return self.get_job(job_id)
        # Never mark a cancel-requested job as succeeded with partial artifacts.
        if bool(cur.get("cancel_requested")) and status == "succeeded":
            return self.mark_job_canceled(job_id, stage="canceled_before_commit")
        now = datetime.now(timezone.utc).isoformat()
        new_status = status if status is not None else cur["status"]
        new_stage = stage if stage is not None else cur["stage"]
        new_in = rows_in if rows_in is not None else cur["rows_in"]
        new_proc = rows_processed if rows_processed is not None else cur["rows_processed"]
        new_run = result_run_id if result_run_id is not None else cur["result_run_id"]
        new_art = artifact_rel_path if artifact_rel_path is not None else cur["artifact_rel_path"]
        new_ec = error_code if error_code is not None else cur["error_code"]
        new_em = error_message if error_message is not None else cur["error_message"]
        self._conn.execute(
            """
            UPDATE jobs SET
                status = ?, stage = ?, rows_in = ?, rows_processed = ?,
                result_run_id = ?, artifact_rel_path = ?, error_code = ?, error_message = ?,
                updated_at_utc = ?
            WHERE job_id = ?
            """,
            (new_status, new_stage, new_in, new_proc, new_run, new_art, new_ec, new_em, now, job_id),
        )
        updated = self.get_job(job_id)
        atomic_write_json(self.jobs_dir / job_id / "state.json", updated)
        return updated

    def is_cancel_requested(self, job_id: str) -> bool:
        row = self._conn.execute("SELECT cancel_requested, status FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        if row is None:
            return False
        return bool(row["cancel_requested"]) or row["status"] in ("cancel_requested", "canceled")

    def mark_job_canceled(self, job_id: str, *, stage: str = "canceled_by_worker") -> dict[str, Any]:
        row = self._conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        if row is None:
            raise KeyError(f"Unknown job_id: {job_id}")
        cur = dict(row)
        if cur["status"] in ("succeeded", "failed", "canceled"):
            return self.get_job(job_id)
        now = datetime.now(timezone.utc).isoformat()
        self._conn.execute(
            "UPDATE jobs SET cancel_requested = 1, status = 'canceled', stage = ?, updated_at_utc = ? WHERE job_id = ?",
            (stage, now, job_id),
        )
        updated = self.get_job(job_id)
        atomic_write_json(self.jobs_dir / job_id / "state.json", updated)
        return updated

    def get_job(self, job_id: str) -> dict[str, Any]:
        row = self._conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        if row is None:
            raise KeyError(f"Unknown job_id: {job_id}")
        out = dict(row)
        out["cancel_requested"] = bool(out["cancel_requested"])
        return out

    def cancel_job(self, job_id: str) -> dict[str, Any]:
        row = self._conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        if row is None:
            raise KeyError(f"Unknown job_id: {job_id}")
        cur = dict(row)
        if cur["status"] in ("succeeded", "failed", "canceled"):
            return self.get_job(job_id)
        now = datetime.now(timezone.utc).isoformat()
        # Distinguish cancel_requested (active worker must confirm stop) vs queued (immediate cancel).
        if cur["status"] == "running":
            self._conn.execute(
                "UPDATE jobs SET cancel_requested = 1, status = 'cancel_requested', stage = 'cancel_requested_by_client', updated_at_utc = ? WHERE job_id = ?",
                (now, job_id),
            )
        else:
            self._conn.execute(
                "UPDATE jobs SET cancel_requested = 1, status = 'canceled', stage = 'canceled_before_start', updated_at_utc = ? WHERE job_id = ?",
                (now, job_id),
            )
        updated = self.get_job(job_id)
        atomic_write_json(self.jobs_dir / job_id / "state.json", updated)
        return updated

    def rel_path(self, path: str | Path) -> str:
        p = Path(path).resolve()
        try:
            return str(p.relative_to(self.workspace_root))
        except ValueError:
            return str(p)

    def publish_attempt_dir(self, staging_dir: Path, run_id: str) -> Path:
        """Atomically publish a completed staging attempt directory into runs/<run_id> without overwriting."""
        final_dir = self.runs_dir / run_id
        if final_dir.exists():
            raise RunImmutabilityError(f"Immutable run directory already exists for run_id '{run_id}'")
        staging_dir.rename(final_dir)
        return final_dir

    def register_run(
        self,
        *,
        run_id: str,
        experiment_id: str | None,
        candidate_id: str | None,
        dataset_id: str | None,
        market: str | None,
        symbol: str | None,
        status: str,
        engine: str,
        semantic_run_digest: str,
        manifest_rel_path: str,
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        try:
            self._conn.execute(
                """
                INSERT INTO runs_index (
                    run_id, experiment_id, candidate_id, dataset_id, market, symbol,
                    status, engine, semantic_run_digest, manifest_rel_path, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    experiment_id,
                    candidate_id,
                    dataset_id,
                    market,
                    symbol,
                    status,
                    engine,
                    semantic_run_digest,
                    manifest_rel_path,
                    now,
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise RunImmutabilityError(f"Immutable run_id '{run_id}' already registered in runs_index") from exc

    def list_runs_rows(
        self,
        *,
        candidate_id: str | None = None,
        experiment_id: str | None = None,
        status: str | None = None,
        market: str | None = None,
        symbol: str | None = None,
        limit: int = 50,
        offset: int = 0,
        cursor: int | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        eff_offset = int(cursor) if cursor is not None else int(offset)
        clauses: list[str] = []
        params: list[Any] = []
        if candidate_id:
            clauses.append("candidate_id = ?")
            params.append(candidate_id)
        if experiment_id:
            clauses.append("experiment_id = ?")
            params.append(experiment_id)
        if status:
            clauses.append("status = ?")
            params.append(status)
        if market:
            clauses.append("market = ?")
            params.append(market)
        if symbol:
            clauses.append("symbol = ?")
            params.append(symbol)
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        total = int(self._conn.execute(f"SELECT COUNT(*) FROM runs_index {where}", params).fetchone()[0])
        rows = self._conn.execute(
            f"SELECT * FROM runs_index {where} ORDER BY created_at_utc DESC, run_id DESC LIMIT ? OFFSET ?",
            [*params, int(limit), eff_offset],
        ).fetchall()
        return [dict(r) for r in rows], total


__all__ = [
    "JobConflictError",
    "ResearchWorkspaceStore",
    "RevisionConflictError",
    "RunImmutabilityError",
    "WorkspaceRoots",
    "atomic_write_bytes",
    "atomic_write_json",
    "canonical_digest",
]
