//! Unified cancellable background task registry for local Rust work (scan/hash/import/benchmark)
//! and Rust-polled external jobs (Recorder MCP / Research MCP), with atomic disk persistence
//! (restarted in-flight tasks marked `interrupted`) and Channel/event push (M-WB3 / WD5).

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackgroundTaskSnapshot {
    pub id: String,
    pub provider: String, // "local_rust" | "recorder_mcp" | "research_mcp" | "benchmark"
    pub provider_job_id: Option<String>,
    pub operation: String,
    pub scope: String,
    pub sequence: u64,
    pub stage: String,
    pub state: String, // "queued" | "running" | "cancel_requested" | "canceled" | "completed" | "failed" | "interrupted"
    pub completed: u64,
    pub total: Option<u64>,
    pub unit: String,
    pub started_at_ms: u64,
    pub updated_at_ms: u64,
    pub error: Option<String>,
    pub result_ref: Option<serde_json::Value>,
    pub cancel_capability: String, // "cooperative" | "remote_cancel" | "none"
}

struct TaskEntry {
    snapshot: BackgroundTaskSnapshot,
    token: CancellationToken,
}

type TaskListener = Arc<dyn Fn(&BackgroundTaskSnapshot) + Send + Sync>;

#[derive(Default, Clone)]
pub struct TaskManager {
    inner: Arc<Mutex<HashMap<String, TaskEntry>>>,
    seq: Arc<Mutex<u64>>,
    storage_path: Arc<Mutex<Option<PathBuf>>>,
    listeners: Arc<Mutex<Vec<TaskListener>>>,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl TaskManager {
    /// Creates a TaskManager backed by a JSON snapshot file. Any previously
    /// `queued`/`running`/`cancel_requested` tasks found on disk are marked `interrupted`.
    pub fn with_storage(path: PathBuf) -> Self {
        let mgr = Self::default();
        if let Ok(mut sp) = mgr.storage_path.lock() {
            *sp = Some(path.clone());
        }
        if let Ok(raw) = fs::read_to_string(&path) {
            if let Ok(mut saved) = serde_json::from_str::<Vec<BackgroundTaskSnapshot>>(&raw) {
                let mut max_seq = 0u64;
                let now = now_ms();
                let mut map = mgr.inner.lock().unwrap_or_else(|e| e.into_inner());
                for snap in &mut saved {
                    if matches!(
                        snap.state.as_str(),
                        "queued" | "running" | "cancel_requested"
                    ) {
                        snap.state = "interrupted".to_string();
                        snap.stage = "上次退出时中断（可重新发起）".to_string();
                        snap.sequence += 1;
                        snap.updated_at_ms = now;
                    }
                    if snap.sequence > max_seq {
                        max_seq = snap.sequence;
                    }
                    let token = CancellationToken::new();
                    token.cancel();
                    map.insert(
                        snap.id.clone(),
                        TaskEntry {
                            snapshot: snap.clone(),
                            token,
                        },
                    );
                }
                drop(map);
                if let Ok(mut s) = mgr.seq.lock() {
                    *s = max_seq;
                }
                mgr.persist_best_effort();
            }
        }
        mgr
    }

    pub fn add_listener(&self, listener: TaskListener) {
        if let Ok(mut g) = self.listeners.lock() {
            g.push(listener);
        }
    }

    fn emit_change(&self, snap: &BackgroundTaskSnapshot) {
        let listeners: Vec<TaskListener> = self
            .listeners
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        for cb in listeners {
            cb(snap);
        }
    }

    fn persist_best_effort(&self) {
        let path_opt = self.storage_path.lock().ok().and_then(|g| g.clone());
        let Some(path) = path_opt else { return };
        let snaps = self.list_tasks();
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Ok(raw) = serde_json::to_string_pretty(&snaps) {
            let tmp = path.with_extension(format!("json.tmp-{}", now_ms()));
            if fs::write(&tmp, raw).is_ok() {
                let _ = fs::rename(&tmp, &path).or_else(|_| {
                    let _ = fs::remove_file(&path);
                    fs::rename(&tmp, &path)
                });
                let _ = fs::remove_file(&tmp);
            }
        }
    }

    fn next_seq(&self) -> u64 {
        let mut g = self.seq.lock().unwrap_or_else(|e| e.into_inner());
        *g += 1;
        *g
    }

    pub fn create_task(
        &self,
        provider: &str,
        operation: &str,
        scope: &str,
        unit: &str,
        total: Option<u64>,
        cancel_capability: &str,
    ) -> (BackgroundTaskSnapshot, CancellationToken) {
        let seq = self.next_seq();
        let now = now_ms();
        let id = format!("task-{now}-{seq}");
        let token = CancellationToken::new();
        let snap = BackgroundTaskSnapshot {
            id: id.clone(),
            provider: provider.to_string(),
            provider_job_id: None,
            operation: operation.to_string(),
            scope: scope.to_string(),
            sequence: 1,
            stage: "已排队".to_string(),
            state: "queued".to_string(),
            completed: 0,
            total,
            unit: unit.to_string(),
            started_at_ms: now,
            updated_at_ms: now,
            error: None,
            result_ref: None,
            cancel_capability: cancel_capability.to_string(),
        };
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.insert(
                id,
                TaskEntry {
                    snapshot: snap.clone(),
                    token: token.clone(),
                },
            );
        }
        self.persist_best_effort();
        self.emit_change(&snap);
        (snap, token)
    }

    pub fn set_provider_job_id(&self, task_id: &str, job_id: String) {
        let mut changed = None;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.get_mut(task_id) {
                entry.snapshot.provider_job_id = Some(job_id);
                entry.snapshot.sequence += 1;
                entry.snapshot.updated_at_ms = now_ms();
                changed = Some(entry.snapshot.clone());
            }
        }
        if let Some(snap) = changed {
            self.persist_best_effort();
            self.emit_change(&snap);
        }
    }

    pub fn update_progress(
        &self,
        task_id: &str,
        stage: &str,
        completed: u64,
        total: Option<u64>,
    ) {
        let mut changed = None;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.get_mut(task_id) {
                if matches!(
                    entry.snapshot.state.as_str(),
                    "completed" | "failed" | "canceled"
                ) {
                    return;
                }
                if entry.snapshot.state == "queued" {
                    entry.snapshot.state = "running".to_string();
                }
                entry.snapshot.stage = stage.to_string();
                entry.snapshot.completed = completed;
                if total.is_some() {
                    entry.snapshot.total = total;
                }
                entry.snapshot.sequence += 1;
                entry.snapshot.updated_at_ms = now_ms();
                changed = Some(entry.snapshot.clone());
            }
        }
        if let Some(snap) = changed {
            self.persist_best_effort();
            self.emit_change(&snap);
        }
    }

    pub fn finish_ok(&self, task_id: &str, stage: &str, result_ref: serde_json::Value) {
        let mut changed = None;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.get_mut(task_id) {
                if matches!(
                    entry.snapshot.state.as_str(),
                    "completed" | "failed" | "canceled"
                ) {
                    return;
                }
                entry.snapshot.state = "completed".to_string();
                entry.snapshot.stage = stage.to_string();
                if let Some(tot) = entry.snapshot.total {
                    entry.snapshot.completed = tot;
                }
                entry.snapshot.result_ref = Some(result_ref);
                entry.snapshot.sequence += 1;
                entry.snapshot.updated_at_ms = now_ms();
                changed = Some(entry.snapshot.clone());
            }
        }
        if let Some(snap) = changed {
            self.persist_best_effort();
            self.emit_change(&snap);
        }
    }

    pub fn finish_canceled(&self, task_id: &str, stage: &str) {
        let mut changed = None;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.get_mut(task_id) {
                if matches!(entry.snapshot.state.as_str(), "completed" | "failed") {
                    return;
                }
                entry.snapshot.state = "canceled".to_string();
                entry.snapshot.stage = stage.to_string();
                entry.snapshot.sequence += 1;
                entry.snapshot.updated_at_ms = now_ms();
                changed = Some(entry.snapshot.clone());
            }
        }
        if let Some(snap) = changed {
            self.persist_best_effort();
            self.emit_change(&snap);
        }
    }

    pub fn finish_failed(&self, task_id: &str, err: String) {
        let mut changed = None;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.get_mut(task_id) {
                if matches!(entry.snapshot.state.as_str(), "completed" | "canceled") {
                    return;
                }
                entry.snapshot.state = "failed".to_string();
                entry.snapshot.stage = "执行失败".to_string();
                entry.snapshot.error = Some(err);
                entry.snapshot.sequence += 1;
                entry.snapshot.updated_at_ms = now_ms();
                changed = Some(entry.snapshot.clone());
            }
        }
        if let Some(snap) = changed {
            self.persist_best_effort();
            self.emit_change(&snap);
        }
    }

    pub fn request_cancel(&self, task_id: &str) -> Option<BackgroundTaskSnapshot> {
        let changed = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let entry = guard.get_mut(task_id)?;
            if matches!(
                entry.snapshot.state.as_str(),
                "completed" | "failed" | "canceled"
            ) {
                return Some(entry.snapshot.clone());
            }
            entry.token.cancel();
            entry.snapshot.state = "cancel_requested".to_string();
            entry.snapshot.stage = "正在停止…".to_string();
            entry.snapshot.sequence += 1;
            entry.snapshot.updated_at_ms = now_ms();
            Some(entry.snapshot.clone())
        };
        if let Some(ref snap) = changed {
            self.persist_best_effort();
            self.emit_change(snap);
        }
        changed
    }

    /// Upserts an external Recorder/Research job snapshot discovered by the Rust-side poller.
    /// Emits & persists only when state, stage, completed, total, or error actually changed.
    pub fn upsert_external_task(&self, mut incoming: BackgroundTaskSnapshot) -> bool {
        let changed = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = guard.get_mut(&incoming.id) {
                let same = existing.snapshot.state == incoming.state
                    && existing.snapshot.stage == incoming.stage
                    && existing.snapshot.completed == incoming.completed
                    && existing.snapshot.total == incoming.total
                    && existing.snapshot.error == incoming.error;
                if same {
                    return false;
                }
                incoming.sequence = existing.snapshot.sequence + 1;
                incoming.started_at_ms = existing.snapshot.started_at_ms;
                incoming.updated_at_ms = now_ms();
                existing.snapshot = incoming.clone();
                Some(incoming)
            } else {
                incoming.sequence = 1;
                if incoming.started_at_ms == 0 {
                    incoming.started_at_ms = now_ms();
                }
                incoming.updated_at_ms = now_ms();
                guard.insert(
                    incoming.id.clone(),
                    TaskEntry {
                        snapshot: incoming.clone(),
                        token: CancellationToken::new(),
                    },
                );
                Some(incoming)
            }
        };
        if let Some(snap) = changed {
            self.persist_best_effort();
            self.emit_change(&snap);
            return true;
        }
        false
    }

    pub fn list_tasks(&self) -> Vec<BackgroundTaskSnapshot> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<BackgroundTaskSnapshot> = guard.values().map(|e| e.snapshot.clone()).collect();
        out.sort_by(|a, b| b.started_at_ms.cmp(&a.started_at_ms));
        out.truncate(80);
        out
    }

    pub fn get_task(&self, task_id: &str) -> Option<BackgroundTaskSnapshot> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.get(task_id).map(|e| e.snapshot.clone())
    }
}
