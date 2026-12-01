//! Unified cancellable background task registry for local Rust work (scan/hash/import/benchmark)
//! matching M-NT4.6 Doc 20 task contract:
//! `id / provider / provider_job_id / operation / scope / sequence / stage / state /
//!  completed / total? / unit / error? / result_ref? / cancel_capability`.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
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

#[derive(Default, Clone)]
pub struct TaskManager {
    inner: Arc<Mutex<HashMap<String, TaskEntry>>>,
    seq: Arc<Mutex<u64>>,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl TaskManager {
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
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.insert(
            id,
            TaskEntry {
                snapshot: snap.clone(),
                token: token.clone(),
            },
        );
        (snap, token)
    }

    pub fn update_progress(
        &self,
        task_id: &str,
        stage: &str,
        completed: u64,
        total: Option<u64>,
    ) {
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
        }
    }

    pub fn finish_ok(&self, task_id: &str, stage: &str, result_ref: serde_json::Value) {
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
        }
    }

    pub fn finish_canceled(&self, task_id: &str, stage: &str) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.get_mut(task_id) {
            if matches!(entry.snapshot.state.as_str(), "completed" | "failed") {
                return;
            }
            entry.snapshot.state = "canceled".to_string();
            entry.snapshot.stage = stage.to_string();
            entry.snapshot.sequence += 1;
            entry.snapshot.updated_at_ms = now_ms();
        }
    }

    pub fn finish_failed(&self, task_id: &str, err: String) {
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
        }
    }

    pub fn request_cancel(&self, task_id: &str) -> Option<BackgroundTaskSnapshot> {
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
    }

    pub fn list_tasks(&self) -> Vec<BackgroundTaskSnapshot> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<BackgroundTaskSnapshot> = guard.values().map(|e| e.snapshot.clone()).collect();
        out.sort_by(|a, b| b.started_at_ms.cmp(&a.started_at_ms));
        out.truncate(50);
        out
    }

    pub fn get_task(&self, task_id: &str) -> Option<BackgroundTaskSnapshot> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.get(task_id).map(|e| e.snapshot.clone())
    }
}
