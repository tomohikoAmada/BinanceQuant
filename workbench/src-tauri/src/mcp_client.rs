//! Persistent stdio MCP subprocess bridge for both Recorder MCP (`binance-data-mcp`)
//! and Research MCP (`bq_research_mcp.py`), with canonical session-identity pooling,
//! sanitized error logs, and clean shutdown.
//!
//! Session identity (M-NT4.6 Work Package A):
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
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Mutex;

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
    stdout: BufReader<ChildStdout>,
    next_id: i64,
    negotiated_protocol: String,
}

#[derive(Default)]
pub struct McpManager {
    /// Keyed strictly by canonical `session_key` (role + SHA-256 of command/args/env).
    clients: Mutex<HashMap<String, ManagedChild>>,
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
        // Canonicalize common directory environment variables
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
        if let Ok(mut guard) = self.clients.lock() {
            for (_k, mut mc) in guard.drain() {
                let _ = mc.child.kill();
                let _ = mc.child.wait();
            }
        }
        if let Ok(mut rg) = self.role_active.lock() {
            rg.clear();
        }
    }

    /// Disconnects either a specific `session_key` or all active sessions matching `server_role`.
    pub fn disconnect(&self, role_or_session_key: &str) -> bool {
        let mut removed = false;
        if let Ok(mut guard) = self.clients.lock() {
            if let Some(mut mc) = guard.remove(role_or_session_key) {
                let _ = mc.child.kill();
                let _ = mc.child.wait();
                removed = true;
            } else {
                let keys_to_remove: Vec<String> = guard
                    .iter()
                    .filter(|(_, mc)| mc.server_role == role_or_session_key)
                    .map(|(k, _)| k.clone())
                    .collect();
                for k in keys_to_remove {
                    if let Some(mut mc) = guard.remove(&k) {
                        let _ = mc.child.kill();
                        let _ = mc.child.wait();
                        removed = true;
                    }
                }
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

    fn ensure_connected(
        &self,
        server_role: &str,
        cfg: &McpEndpointConfig,
    ) -> Result<String, String> {
        let session_key = compute_session_key(server_role, cfg);

        let mut guard = self
            .clients
            .lock()
            .map_err(|_| "MCP mutex poisoned".to_string())?;

        // Check if existing child for this exact session_key is still alive
        if let Some(existing) = guard.get_mut(&session_key) {
            match existing.child.try_wait() {
                Ok(None) => return Ok(session_key),
                _ => {
                    if let Some(mut dead) = guard.remove(&session_key) {
                        let _ = dead.child.kill();
                        let _ = dead.child.wait();
                    }
                }
            }
        }

        // If this role previously pointed at a DIFFERENT session_key (e.g. switched workspace A -> B),
        // cleanly terminate the old subprocess for that role so it never leaks or accepts stale calls.
        let prev_key_for_role = self
            .role_active
            .lock()
            .ok()
            .and_then(|rg| rg.get(server_role).cloned());
        if let Some(old_key) = prev_key_for_role {
            if old_key != session_key {
                if let Some(mut old_mc) = guard.remove(&old_key) {
                    let _ = old_mc.child.kill();
                    let _ = old_mc.child.wait();
                }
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
        let stdout = BufReader::new(child.stdout.take().ok_or("Missing child stdout")?);

        let mut mc = ManagedChild {
            server_role: server_role.to_string(),
            session_key: session_key.clone(),
            child,
            stdin,
            stdout,
            next_id: 1,
            negotiated_protocol: "2025-11-25".to_string(),
        };

        // Initialize handshake
        let init_req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": mc.next_id,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-11-25",
                "clientInfo": {"name": "BinanceResearchWorkbench", "version": "0.4.6"},
                "capabilities": {}
            }
        });
        mc.next_id += 1;
        let line = serde_json::to_string(&init_req).map_err(|e| e.to_string())? + "\n";
        mc.stdin.write_all(line.as_bytes()).map_err(|e| e.to_string())?;
        mc.stdin.flush().map_err(|e| e.to_string())?;

        let mut resp_buf = String::new();
        mc.stdout
            .read_line(&mut resp_buf)
            .map_err(|e| format!("MCP init read failed: {e}"))?;
        let init_resp: serde_json::Value =
            serde_json::from_str(&resp_buf).map_err(|e| format!("Invalid MCP init JSON: {e}"))?;
        if let Some(proto) = init_resp
            .pointer("/result/protocolVersion")
            .and_then(|v| v.as_str())
        {
            mc.negotiated_protocol = proto.to_string();
        }

        // notifications/initialized
        let notif = serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
        let nline = serde_json::to_string(&notif).map_err(|e| e.to_string())? + "\n";
        mc.stdin.write_all(nline.as_bytes()).map_err(|e| e.to_string())?;
        mc.stdin.flush().map_err(|e| e.to_string())?;

        guard.insert(session_key.clone(), mc);
        if let Ok(mut rg) = self.role_active.lock() {
            rg.insert(server_role.to_string(), session_key.clone());
        }
        Ok(session_key)
    }

    pub fn call_rpc_with_provenance(
        &self,
        server_role: &str,
        cfg: &McpEndpointConfig,
        method: &str,
        params: serde_json::Value,
    ) -> Result<(serde_json::Value, McpCallProvenance), String> {
        let session_key = self.ensure_connected(server_role, cfg)?;
        let mut guard = self
            .clients
            .lock()
            .map_err(|_| "MCP mutex poisoned".to_string())?;
        let mc = guard
            .get_mut(&session_key)
            .ok_or("MCP client session missing")?;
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
            if let Some(mut broken) = guard.remove(&session_key) {
                let _ = broken.child.kill();
                let _ = broken.child.wait();
            }
            return Err(redact_secrets(&format!("MCP write error: {err}")));
        }
        let mut line = String::new();
        if let Err(err) = mc.stdout.read_line(&mut line) {
            if let Some(mut broken) = guard.remove(&session_key) {
                let _ = broken.child.kill();
                let _ = broken.child.wait();
            }
            return Err(redact_secrets(&format!("MCP read error: {err}")));
        }
        if line.trim().is_empty() {
            if let Some(mut broken) = guard.remove(&session_key) {
                let _ = broken.child.kill();
                let _ = broken.child.wait();
            }
            return Err(format!("MCP server {session_key} closed stdio stream"));
        }
        let resp: serde_json::Value = serde_json::from_str(&line)
            .map_err(|e| format!("Invalid MCP JSON response: {e}"))?;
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
