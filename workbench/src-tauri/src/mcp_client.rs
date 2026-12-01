//! Persistent stdio MCP subprocess bridge for both Recorder MCP (`binance-data-mcp`)
//! and Research MCP (`bq_research_mcp.py`), with canonical session-identity pooling,
//! per-session lock isolation (registry lock never held across stdio I/O),
//! deadline-bounded JSON-RPC ID-matched dispatch, `isError` detection, and sanitized logs.
//!
//! Session identity (M-NT4.6):
//! Child processes are strictly keyed by the canonical SHA-256 of
//! `(server_role, canonical_command, canonical_args, sorted_env)` — NEVER by bare role name
//! (`"research"` / `"recorder"`). Switching workspaces or data directories immediately
//! isolates the new target in its own subprocess and retires stale sessions for that role.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

pub const DEFAULT_MCP_TIMEOUT_MS: u64 = 120_000;
const INIT_TIMEOUT_MS: u64 = 20_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpEndpointConfig {
    pub command: String,
    pub args: Vec<String>,
    pub env: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpCallProvenance {
    pub server_role: String,
    pub session_key: String,
    pub negotiated_protocol: String,
    pub pid: u32,
}

struct ManagedChild {
    server_role: String,
    session_key: String,
    child: Child,
    stdin: ChildStdin,
    rx: Receiver<Result<String, String>>,
    next_id: i64,
    negotiated_protocol: String,
}

impl ManagedChild {
    fn kill_and_wait(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    fn read_response_for_id(
        &mut self,
        expected_id: i64,
        timeout: Duration,
    ) -> Result<serde_json::Value, String> {
        let deadline = Instant::now() + timeout;
        loop {
            let now = Instant::now();
            if now >= deadline {
                return Err(format!(
                    "MCP 请求超时（>{}ms，session={}，id={}）",
                    timeout.as_millis(),
                    self.session_key,
                    expected_id
                ));
            }
            let remaining = deadline.saturating_duration_since(now);
            match self.rx.recv_timeout(remaining) {
                Ok(Ok(line)) => {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) else {
                        continue;
                    };
                    // Skip server notifications (no `id` field)
                    let Some(id_val) = val.get("id") else {
                        continue;
                    };
                    let matches = id_val.as_i64() == Some(expected_id)
                        || id_val.as_str() == Some(&expected_id.to_string());
                    if matches {
                        return Ok(val);
                    }
                }
                Ok(Err(eof_or_io)) => {
                    return Err(format!(
                        "MCP 服务 {} 流中断: {}",
                        self.session_key, eof_or_io
                    ));
                }
                Err(RecvTimeoutError::Timeout) => {
                    return Err(format!(
                        "MCP 请求超时（>{}ms，session={}，id={}）",
                        timeout.as_millis(),
                        self.session_key,
                        expected_id
                    ));
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(format!("MCP 服务 {} 已关闭 stdio 通道", self.session_key));
                }
            }
        }
    }
}

#[derive(Default)]
pub struct McpManager {
    /// Registry lock is ONLY held for O(1) lookup/insert/remove — NEVER held across stdio I/O!
    clients: Mutex<HashMap<String, Arc<Mutex<ManagedChild>>>>,
    /// Tracks latest active `session_key` per logical role (`"research"`, `"recorder"`, etc.).
    role_active: Mutex<HashMap<String, String>>,
}

pub fn redact_secrets(raw: &str) -> String {
    let mut out = raw.to_string();
    for needle in [
        "apiKey=",
        "signature=",
        "X-MBX-APIKEY",
        "CF-Access-Client-Secret",
        "BINANCE_API_SECRET",
    ] {
        if let Some(pos) = out.find(needle) {
            out.replace_range(pos.., &format!("{needle}***REDACTED***"));
        }
    }
    out
}

/// Strictly unwraps an MCP `tools/call` response and turns `isError: true` into `Err(...)`
/// so tool errors NEVER silently fall back to `OK`!
pub fn unwrap_mcp_tool_result(
    tool_name: &str,
    res: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let is_error = res
        .get("isError")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    let extracted = if let Some(sc) = res.get("structuredContent") {
        sc.clone()
    } else if let Some(txt) = res.pointer("/content/0/text").and_then(|v| v.as_str()) {
        serde_json::from_str::<serde_json::Value>(txt)
            .unwrap_or_else(|_| serde_json::Value::String(txt.to_string()))
    } else {
        res.clone()
    };

    if is_error {
        let msg = if let Some(s) = extracted.as_str() {
            s.to_string()
        } else if let Some(s) = extracted
            .get("error")
            .or_else(|| extracted.get("message"))
            .or_else(|| extracted.get("reason"))
            .and_then(|v| v.as_str())
        {
            s.to_string()
        } else {
            extracted.to_string()
        };
        return Err(redact_secrets(&format!(
            "MCP 工具 {tool_name} 返回错误 (isError=true): {msg}"
        )));
    }

    Ok(extracted)
}

fn canonicalize_maybe_path(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let pb = PathBuf::from(trimmed);
    if pb.exists() {
        if let Ok(canon) = fs::canonicalize(&pb) {
            return canon.to_string_lossy().to_string();
        }
    } else if let (Some(parent), Some(name)) = (pb.parent(), pb.file_name()) {
        if !parent.as_os_str().is_empty() && parent.exists() {
            if let Ok(canon_parent) = fs::canonicalize(parent) {
                return canon_parent.join(name).to_string_lossy().to_string();
            }
        }
    }
    trimmed.to_string()
}

/// Computes a deterministic canonical session identity key incorporating the server role,
/// canonical command, canonicalized arguments, and sorted environment variables.
pub fn compute_session_key(server_role: &str, cfg: &McpEndpointConfig) -> String {
    let mut hasher = Sha256::new();
    hasher.update(server_role.trim().as_bytes());
    hasher.update(b"\0cmd:");
    hasher.update(canonicalize_maybe_path(&cfg.command).as_bytes());
    hasher.update(b"\0args:");
    for arg in &cfg.args {
        hasher.update(b"\x1f");
        hasher.update(canonicalize_maybe_path(arg).as_bytes());
    }
    hasher.update(b"\0env:");
    let sorted_env: BTreeMap<&String, &String> = cfg.env.iter().collect();
    for (k, v) in sorted_env {
        hasher.update(b"\x1f");
        hasher.update(k.as_bytes());
        hasher.update(b"=");
        let norm_v = if k.ends_with("_DIR")
            || k.ends_with("_ROOT")
            || k.ends_with("_WORKSPACE")
            || k.ends_with("_PATH")
        {
            canonicalize_maybe_path(v)
        } else {
            v.to_string()
        };
        hasher.update(norm_v.as_bytes());
    }
    let digest = hex::encode(hasher.finalize());
    format!("{}:{}", server_role.trim(), &digest[..16])
}

impl Drop for McpManager {
    fn drop(&mut self) {
        self.shutdown_all();
    }
}

impl McpManager {
    pub fn shutdown_all(&self) {
        let removed: Vec<Arc<Mutex<ManagedChild>>> = self
            .clients
            .lock()
            .map(|mut g| g.drain().map(|(_, v)| v).collect())
            .unwrap_or_default();
        for mc_arc in removed {
            if let Ok(mut mc) = mc_arc.lock() {
                mc.kill_and_wait();
            }
        }
        if let Ok(mut rg) = self.role_active.lock() {
            rg.clear();
        }
    }

    /// Disconnects either a specific `session_key` or all active sessions matching `server_role`.
    pub fn disconnect(&self, role_or_session_key: &str) -> bool {
        let mut to_kill: Vec<Arc<Mutex<ManagedChild>>> = Vec::new();
        if let Ok(mut guard) = self.clients.lock() {
            if let Some(mc) = guard.remove(role_or_session_key) {
                to_kill.push(mc);
            } else {
                let keys_to_remove: Vec<String> = guard
                    .keys()
                    .filter(|k| k.starts_with(&format!("{role_or_session_key}:")))
                    .cloned()
                    .collect();
                for k in keys_to_remove {
                    if let Some(mc) = guard.remove(&k) {
                        to_kill.push(mc);
                    }
                }
            }
        }
        let removed = !to_kill.is_empty();
        for mc_arc in to_kill {
            if let Ok(mut mc) = mc_arc.lock() {
                mc.kill_and_wait();
            }
        }
        if let Ok(mut rg) = self.role_active.lock() {
            rg.remove(role_or_session_key);
            rg.retain(|_, v| v != role_or_session_key);
        }
        removed
    }

    pub fn active_sessions(&self) -> HashMap<String, String> {
        self.role_active
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    fn remove_session(&self, session_key: &str) {
        let removed = self.clients.lock().ok().and_then(|mut g| g.remove(session_key));
        if let Some(mc_arc) = removed {
            if let Ok(mut mc) = mc_arc.lock() {
                mc.kill_and_wait();
            }
        }
    }

    fn ensure_connected(
        &self,
        server_role: &str,
        cfg: &McpEndpointConfig,
    ) -> Result<(String, Arc<Mutex<ManagedChild>>), String> {
        let session_key = compute_session_key(server_role, cfg);

        // Fast path: check registry briefly without holding lock across I/O
        let existing_arc = self
            .clients
            .lock()
            .map_err(|_| "MCP mutex poisoned".to_string())?
            .get(&session_key)
            .cloned();

        if let Some(arc) = existing_arc {
            let alive = arc
                .lock()
                .ok()
                .map(|mut mc| matches!(mc.child.try_wait(), Ok(None)))
                .unwrap_or(false);
            if alive {
                return Ok((session_key, arc));
            }
            self.remove_session(&session_key);
        }

        // Retire previous session for this logical role if switching workspace/data_root (A -> B isolation)
        let prev_key_for_role = self
            .role_active
            .lock()
            .ok()
            .and_then(|rg| rg.get(server_role).cloned());
        if let Some(old_key) = prev_key_for_role {
            if old_key != session_key {
                self.remove_session(&old_key);
            }
        }

        let cmd_path = PathBuf::from(&cfg.command);
        if cfg.command.contains(std::path::MAIN_SEPARATOR) && !cmd_path.exists() {
            return Err(format!("MCP 可执行文件不存在: {}", cfg.command));
        }

        let mut cmd = Command::new(&cfg.command);
        cmd.args(&cfg.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        for (k, v) in &cfg.env {
            cmd.env(k, v);
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| redact_secrets(&format!("启动 MCP {server_role} 失败: {e}")))?;
        let stdin = child.stdin.take().ok_or("Missing child stdin")?;
        let stdout = child.stdout.take().ok_or("Missing child stdout")?;

        let (tx, rx) = mpsc::channel::<Result<String, String>>();
        thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            loop {
                let mut buf = String::new();
                match reader.read_line(&mut buf) {
                    Ok(0) => {
                        let _ = tx.send(Err("EOF".to_string()));
                        break;
                    }
                    Ok(_) => {
                        if tx.send(Ok(buf)).is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(format!("read_line error: {e}")));
                        break;
                    }
                }
            }
        });

        let mut mc = ManagedChild {
            server_role: server_role.to_string(),
            session_key: session_key.clone(),
            child,
            stdin,
            rx,
            next_id: 1,
            negotiated_protocol: "2025-11-25".to_string(),
        };

        // Initialize handshake with deadline
        let init_id = mc.next_id;
        mc.next_id += 1;
        let init_req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": init_id,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-11-25",
                "clientInfo": {"name": "BinanceResearchWorkbench", "version": "0.4.6"},
                "capabilities": {}
            }
        });
        let line = serde_json::to_string(&init_req).map_err(|e| e.to_string())? + "\n";
        if let Err(e) = mc.stdin.write_all(line.as_bytes()).and_then(|_| mc.stdin.flush()) {
            mc.kill_and_wait();
            return Err(format!("MCP init write failed: {e}"));
        }

        let init_resp = match mc.read_response_for_id(init_id, Duration::from_millis(INIT_TIMEOUT_MS)) {
            Ok(v) => v,
            Err(e) => {
                mc.kill_and_wait();
                return Err(format!("MCP init failed: {e}"));
            }
        };
        if let Some(proto) = init_resp
            .pointer("/result/protocolVersion")
            .and_then(|v| v.as_str())
        {
            mc.negotiated_protocol = proto.to_string();
        }

        // notifications/initialized
        let notif = serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
        let nline = serde_json::to_string(&notif).map_err(|e| e.to_string())? + "\n";
        if let Err(e) = mc.stdin.write_all(nline.as_bytes()).and_then(|_| mc.stdin.flush()) {
            mc.kill_and_wait();
            return Err(format!("MCP initialized notification failed: {e}"));
        }

        let arc = Arc::new(Mutex::new(mc));
        {
            let mut guard = self
                .clients
                .lock()
                .map_err(|_| "MCP mutex poisoned".to_string())?;
            guard.insert(session_key.clone(), arc.clone());
        }
        if let Ok(mut rg) = self.role_active.lock() {
            rg.insert(server_role.to_string(), session_key.clone());
        }
        Ok((session_key, arc))
    }

    pub fn call_rpc_with_timeout(
        &self,
        server_role: &str,
        cfg: &McpEndpointConfig,
        method: &str,
        params: serde_json::Value,
        timeout_ms: u64,
    ) -> Result<(serde_json::Value, McpCallProvenance), String> {
        let (session_key, mc_arc) = self.ensure_connected(server_role, cfg)?;
        let mut mc = mc_arc
            .lock()
            .map_err(|_| "MCP session mutex poisoned".to_string())?;

        let req_id = mc.next_id;
        mc.next_id += 1;
        let req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method,
            "params": params,
        });
        let raw = serde_json::to_string(&req).map_err(|e| e.to_string())? + "\n";
        if let Err(err) = mc.stdin.write_all(raw.as_bytes()).and_then(|_| mc.stdin.flush()) {
            mc.kill_and_wait();
            drop(mc);
            self.remove_session(&session_key);
            return Err(redact_secrets(&format!("MCP write error: {err}")));
        }

        let resp = match mc.read_response_for_id(req_id, Duration::from_millis(timeout_ms)) {
            Ok(v) => v,
            Err(err) => {
                mc.kill_and_wait();
                drop(mc);
                self.remove_session(&session_key);
                return Err(redact_secrets(&err));
            }
        };

        if let Some(err_obj) = resp.get("error") {
            return Err(redact_secrets(&format!("MCP RPC error: {err_obj}")));
        }
        let provenance = McpCallProvenance {
            server_role: mc.server_role.clone(),
            session_key: mc.session_key.clone(),
            negotiated_protocol: mc.negotiated_protocol.clone(),
            pid: mc.child.id(),
        };
        Ok((
            resp.get("result").cloned().unwrap_or(serde_json::Value::Null),
            provenance,
        ))
    }

    pub fn call_rpc_with_provenance(
        &self,
        server_role: &str,
        cfg: &McpEndpointConfig,
        method: &str,
        params: serde_json::Value,
    ) -> Result<(serde_json::Value, McpCallProvenance), String> {
        self.call_rpc_with_timeout(server_role, cfg, method, params, DEFAULT_MCP_TIMEOUT_MS)
    }

    pub fn call_rpc(
        &self,
        server_role: &str,
        cfg: &McpEndpointConfig,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        let (val, _prov) = self.call_rpc_with_provenance(server_role, cfg, method, params)?;
        Ok(val)
    }
}
