//! Persistent stdio MCP subprocess bridge for both Recorder MCP (`binance-data-mcp`)
//! and Research MCP (`bq_research_mcp.py`), with sanitized error logs and clean shutdown.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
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

struct ManagedChild {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next_id: i64,
    negotiated_protocol: String,
}

#[derive(Default)]
pub struct McpManager {
    clients: Mutex<HashMap<String, ManagedChild>>,
}

pub fn redact_secrets(raw: &str) -> String {
    let mut out = raw.to_string();
    for needle in ["apiKey=", "signature=", "X-MBX-APIKEY", "CF-Access-Client-Secret"] {
        if let Some(pos) = out.find(needle) {
            out.replace_range(pos.., &format!("{needle}***REDACTED***"));
        }
    }
    out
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
    }

    pub fn disconnect(&self, server_key: &str) -> bool {
        if let Ok(mut guard) = self.clients.lock() {
            if let Some(mut mc) = guard.remove(server_key) {
                let _ = mc.child.kill();
                let _ = mc.child.wait();
                return true;
            }
        }
        false
    }

    fn ensure_connected(
        &self,
        server_key: &str,
        cfg: &McpEndpointConfig,
    ) -> Result<(), String> {
        let mut guard = self.clients.lock().map_err(|_| "MCP mutex poisoned".to_string())?;
        if guard.contains_key(server_key) {
            return Ok(());
        }
        let cmd_path = PathBuf::from(&cfg.command);
        if cfg.command.contains(std::path::MAIN_SEPARATOR) && !cmd_path.exists() {
            return Err(format!("MCP binary not found: {}", cfg.command));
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
            .map_err(|e| redact_secrets(&format!("Failed spawning MCP {server_key}: {e}")))?;
        let stdin = child.stdin.take().ok_or("Missing child stdin")?;
        let stdout = BufReader::new(child.stdout.take().ok_or("Missing child stdout")?);

        let mut mc = ManagedChild {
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
        if let Some(proto) = init_resp.pointer("/result/protocolVersion").and_then(|v| v.as_str()) {
            mc.negotiated_protocol = proto.to_string();
        }

        // notifications/initialized
        let notif = serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
        let nline = serde_json::to_string(&notif).map_err(|e| e.to_string())? + "\n";
        mc.stdin.write_all(nline.as_bytes()).map_err(|e| e.to_string())?;
        mc.stdin.flush().map_err(|e| e.to_string())?;

        guard.insert(server_key.to_string(), mc);
        Ok(())
    }

    pub fn call_rpc(
        &self,
        server_key: &str,
        cfg: &McpEndpointConfig,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.ensure_connected(server_key, cfg)?;
        let mut guard = self.clients.lock().map_err(|_| "MCP mutex poisoned".to_string())?;
        let mc = guard.get_mut(server_key).ok_or("MCP client missing")?;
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
            guard.remove(server_key);
            return Err(redact_secrets(&format!("MCP write error: {err}")));
        }
        let mut line = String::new();
        if let Err(err) = mc.stdout.read_line(&mut line) {
            guard.remove(server_key);
            return Err(redact_secrets(&format!("MCP read error: {err}")));
        }
        if line.trim().is_empty() {
            guard.remove(server_key);
            return Err(format!("MCP server {server_key} closed stdio stream"));
        }
        let resp: serde_json::Value =
            serde_json::from_str(&line).map_err(|e| format!("Invalid MCP JSON response: {e}"))?;
        if let Some(err_obj) = resp.get("error") {
            return Err(redact_secrets(&format!("MCP RPC error: {err_obj}")));
        }
        Ok(resp.get("result").cloned().unwrap_or(serde_json::Value::Null))
    }
}
