pub mod directory_adapter;
pub mod mcp_client;
pub mod sqlite_index;

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tauri::{Manager, State};

use directory_adapter::{DataRootInspection, ResearchWorkspaceInspection};
use mcp_client::{McpEndpointConfig, McpManager};
use sqlite_index::{ChartWindowResponse, PerfBenchmarkReport};

const EMBEDDED_CAPABILITIES: &str = include_str!("../resources/aligned_capabilities.json");

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkbenchConfig {
    pub default_data_root: String,
    pub default_workspace_root: String,
    pub default_recorder_bin: String,
    pub default_python_bin: String,
    pub default_research_script: String,
    pub platform: String,
}

fn find_repo_root() -> PathBuf {
    let mut cur = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    for _ in 0..6 {
        if cur.join("bq_research").is_dir() && cur.join("scripts").is_dir() {
            return cur;
        }
        if let Some(p) = cur.parent() {
            cur = p.to_path_buf();
        } else {
            break;
        }
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| PathBuf::from("."))
}

fn default_home_dir() -> PathBuf {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

#[tauri::command]
fn get_initial_config() -> WorkbenchConfig {
    let repo_root = find_repo_root();
    let home = default_home_dir();
    let default_data = std::env::var("BINANCE_MCP_DATA_DIR")
        .unwrap_or_else(|_| home.join("binance-mcp-data").to_string_lossy().to_string());
    let default_ws = std::env::var("BINANCE_RESEARCH_WORKSPACE")
        .unwrap_or_else(|_| home.join("binance-research-workspace").to_string_lossy().to_string());

    let rec_bin_name = if cfg!(windows) {
        "binance-data-mcp.exe"
    } else {
        "binance-data-mcp"
    };
    let rec_bin = std::env::var("BINANCE_DATA_MCP_BIN").unwrap_or_else(|_| {
        repo_root
            .parent()
            .unwrap_or(&repo_root)
            .join("BinanceMarketDataRecorder")
            .join("mcp")
            .join("bin")
            .join(rec_bin_name)
            .to_string_lossy()
            .to_string()
    });

    let py_bin = if cfg!(windows) {
        repo_root.join(".venv-nautilus-bmd1").join("Scripts").join("python.exe")
    } else {
        repo_root.join(".venv-nautilus-bmd1").join("bin").join("python")
    };
    let py_str = if py_bin.is_file() {
        py_bin.to_string_lossy().to_string()
    } else if cfg!(windows) {
        "python".to_string()
    } else {
        "python3".to_string()
    };

    WorkbenchConfig {
        default_data_root: default_data,
        default_workspace_root: default_ws,
        default_recorder_bin: rec_bin,
        default_python_bin: py_str,
        default_research_script: repo_root
            .join("scripts")
            .join("bq_research_mcp.py")
            .to_string_lossy()
            .to_string(),
        platform: format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH),
    }
}

#[tauri::command]
fn get_aligned_capabilities() -> Result<serde_json::Value, String> {
    serde_json::from_str(EMBEDDED_CAPABILITIES).map_err(|e| format!("Invalid aligned capabilities JSON: {e}"))
}

#[tauri::command]
fn inspect_data_root(path: String, offline: bool) -> Result<DataRootInspection, String> {
    directory_adapter::inspect_data_root(Path::new(&path), offline)
}

#[tauri::command]
fn inspect_research_workspace(path: String) -> Result<ResearchWorkspaceInspection, String> {
    directory_adapter::inspect_research_workspace(Path::new(&path))
}

#[tauri::command]
fn rebuild_tick_index(
    workspace_root: String,
    market: String,
    symbol: String,
    rows_count: Option<usize>,
) -> Result<serde_json::Value, String> {
    let idx_path = Path::new(&workspace_root).join("workbench_index.sqlite3");
    let cnt = rows_count.unwrap_or(50_000).clamp(100, 1_500_000);
    let ms = sqlite_index::seed_synthetic_or_file_ticks(
        &idx_path,
        &market,
        &symbol,
        cnt,
        1_795_800_000_000_000_000,
        1_000_000,
        true,
    )?;
    Ok(serde_json::json!({
        "status": "OK",
        "index_path": idx_path.to_string_lossy(),
        "rows_indexed": cnt,
        "elapsed_ms": ms,
    }))
}

#[tauri::command]
fn query_chart_window(
    workspace_root: String,
    market: String,
    symbol: String,
    start_ns: Option<String>,
    end_ns: Option<String>,
    max_buckets: Option<usize>,
) -> Result<ChartWindowResponse, String> {
    let idx_path = Path::new(&workspace_root).join("workbench_index.sqlite3");
    let s_ns = start_ns.and_then(|s| s.parse::<i64>().ok());
    let e_ns = end_ns.and_then(|s| s.parse::<i64>().ok());
    sqlite_index::query_chart_window(
        &idx_path,
        &market,
        &symbol,
        s_ns,
        e_ns,
        max_buckets.unwrap_or(480),
    )
}

#[tauri::command]
fn run_perf_benchmark_1m(workspace_root: String) -> Result<PerfBenchmarkReport, String> {
    let idx_path = Path::new(&workspace_root).join("workbench_bench_1m.sqlite3");
    sqlite_index::run_1m_benchmark(&idx_path)
}

#[tauri::command]
fn mcp_call_tool(
    manager: State<'_, McpManager>,
    server: String,
    command: String,
    args: Vec<String>,
    env: HashMap<String, String>,
    tool_name: String,
    arguments: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let cfg = McpEndpointConfig { command, args, env };
    let res = manager.call_rpc(
        &server,
        &cfg,
        "tools/call",
        serde_json::json!({"name": tool_name, "arguments": arguments}),
    )?;
    if let Some(sc) = res.get("structuredContent") {
        return Ok(sc.clone());
    }
    if let Some(txt) = res.pointer("/content/0/text").and_then(|v| v.as_str()) {
        if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(txt) {
            return Ok(parsed);
        }
    }
    Ok(res)
}

#[tauri::command]
fn mcp_list_tools(
    manager: State<'_, McpManager>,
    server: String,
    command: String,
    args: Vec<String>,
    env: HashMap<String, String>,
) -> Result<serde_json::Value, String> {
    let cfg = McpEndpointConfig { command, args, env };
    manager.call_rpc(&server, &cfg, "tools/list", serde_json::json!({}))
}

#[tauri::command]
fn mcp_disconnect(manager: State<'_, McpManager>, server: String) -> bool {
    manager.disconnect(&server)
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .manage(McpManager::default())
        .invoke_handler(tauri::generate_handler![
            get_initial_config,
            get_aligned_capabilities,
            inspect_data_root,
            inspect_research_workspace,
            rebuild_tick_index,
            query_chart_window,
            run_perf_benchmark_1m,
            mcp_call_tool,
            mcp_list_tools,
            mcp_disconnect,
        ])
        .on_window_event(|window, event| {
            if let tauri::WindowEvent::Destroyed = event {
                let mgr = window.state::<McpManager>();
                mgr.shutdown_all();
            }
        })
        .run(tauri::generate_context!())
        .expect("error while running BinanceResearchWorkbench");
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn tmp_dir(prefix: &str) -> PathBuf {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let p = std::env::temp_dir().join(format!("{prefix}_{nanos}"));
        fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn test_go_sha16_cache_unicode_path_partial_isolation_and_offline_guard() {
        // Unicode + space directory path portability test (4.6a requirement)
        let root = tmp_dir("wb 测 试");
        let rec = root.join("recorder");
        let chunk_id = "019ab999-0000-7000-8000-000000000001";
        let raw_rel = format!("spot/BTCUSDT/book_ticker/2026-11-30/{chunk_id}.raw.zst");
        let raw_file = rec.join("storage").join("s1").join(&raw_rel);
        fs::create_dir_all(raw_file.parent().unwrap()).unwrap();
        let raw_bytes = b"synthetic-sealed-zstd-payload";
        fs::write(&raw_file, raw_bytes).unwrap();
        let sha_hex = hex::encode(Sha256::digest(raw_bytes));
        fs::write(format!("{}.sha256", raw_file.to_string_lossy()), r#"{"ok":true}"#).unwrap();
        // Add an incomplete .partial file that MUST be excluded from verified counts!
        fs::write(rec.join("storage").join("s1").join("incomplete.raw.zst.partial"), b"partial").unwrap();

        let chunks_line = serde_json::json!({
            "chunk_id": chunk_id,
            "market": "spot",
            "symbol": "BTCUSDT",
            "stream": "book_ticker",
            "storage_id": "s1",
            "target_relative_path": raw_rel,
            "stored_sha256": sha_hex,
            "stored_bytes": raw_bytes.len(),
            "ready": true,
            "gap": false,
            "receive_time_utc_range_ns": {"min": 1795800000000000000i64, "max": 1795800005000000000i64}
        });
        let chunks_bytes = format!("{}\n", chunks_line).into_bytes();
        let chunks_sha = hex::encode(Sha256::digest(&chunks_bytes));
        let snap_dir = rec
            .join("snapshots")
            .join("spot")
            .join("spot_btcusdt_bbo")
            .join(&chunks_sha[..16]);
        fs::create_dir_all(&snap_dir).unwrap();
        fs::write(snap_dir.join("chunks.jsonl"), &chunks_bytes).unwrap();

        let manifest = serde_json::json!({
            "revision_id": "rev-unicode-1",
            "archive_targets": {
                "remote_srv": {"local_path": "/var/lib/sbmdr/remote-forbidden"}
            },
            "partitions": [{
                "partition_id": "spot_btcusdt_bbo",
                "market": "spot",
                "symbol": "BTCUSDT",
                "stream": "book_ticker",
                "files": {"chunks_jsonl": {"sha256": chunks_sha}}
            }]
        });
        let m_bytes = serde_json::to_vec(&manifest).unwrap();
        let m_sha = hex::encode(Sha256::digest(&m_bytes));
        fs::create_dir_all(rec.join("revisions").join("rev-unicode-1")).unwrap();
        fs::write(rec.join("revisions").join("rev-unicode-1").join("manifest.json"), &m_bytes).unwrap();
        fs::write(
            rec.join("latest.json"),
            serde_json::json!({
                "revision_id": "rev-unicode-1",
                "manifest_rel_path": "revisions/rev-unicode-1/manifest.json",
                "manifest_sha256": m_sha
            })
            .to_string(),
        )
        .unwrap();

        let insp = directory_adapter::inspect_data_root(&root, true).unwrap();
        assert_eq!(insp.status, "OK");
        assert_eq!(insp.source_kind, "go_recorder_cache");
        assert_eq!(insp.indexed_chunks_total, 1);
        assert_eq!(insp.locally_cached_raw_total, 1);
        assert_eq!(insp.verified_chunks_total, 1);
        assert_eq!(insp.partial_files_ignored, 1);
        assert_eq!(insp.remote_paths_blocked_offline, 1);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn test_sqlite_1m_tick_index_and_zoom_performance_budget() {
        let root = tmp_dir("wb_perf_1m");
        let db_path = root.join("bench_1m.sqlite3");
        let rep = sqlite_index::run_1m_benchmark(&db_path).unwrap();
        println!("PERF_1M_REPORT={}", serde_json::to_string(&rep).unwrap());
        assert_eq!(rep.total_rows, 1_000_000);
        assert!(
            rep.cold_index_ms <= 3000.0,
            "Cold index 1M ticks exceeded 3000ms budget: {:.1}ms",
            rep.cold_index_ms
        );
        assert!(
            rep.zoom_p95_ms <= 300.0,
            "Zoom p95 exceeded 300ms budget: {:.1}ms",
            rep.zoom_p95_ms
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn test_real_local_recorder_cache_if_present() {
        let home = default_home_dir();
        let data_dir = home.join("binance-mcp-data");
        if !data_dir.join("recorder").join("latest.json").is_file() {
            println!("SKIP_REAL_CACHE_NOT_PRESENT");
            return;
        }
        let insp = directory_adapter::inspect_data_root(&data_dir, true).unwrap();
        println!(
            "REAL_CACHE_INSPECTION rev={:?} partitions={} indexed={} cached={} verified={} partial_ignored={} remote_blocked={}",
            insp.revision_id,
            insp.partitions_total,
            insp.indexed_chunks_total,
            insp.locally_cached_raw_total,
            insp.verified_chunks_total,
            insp.partial_files_ignored,
            insp.remote_paths_blocked_offline
        );
        assert_eq!(insp.status, "OK");
        assert!(insp.indexed_chunks_total > 0);
        assert!(insp.verified_chunks_total > 0);
    }

    #[test]
    fn test_stdio_mcp_manager_roundtrip_research() {
        let cfg = get_initial_config();
        let script = PathBuf::from(&cfg.default_research_script);
        if !script.is_file() {
            return;
        }
        let ws = tmp_dir("wb_rust_mcp_ws");
        let mgr = McpManager::default();
        let endpoint = McpEndpointConfig {
            command: cfg.default_python_bin,
            args: vec![
                cfg.default_research_script,
                "--workspace".to_string(),
                ws.to_string_lossy().to_string(),
            ],
            env: HashMap::new(),
        };
        let list_res = mgr
            .call_rpc("research_test", &endpoint, "tools/list", serde_json::json!({}))
            .unwrap();
        let tools = list_res.get("tools").and_then(|v| v.as_array()).unwrap();
        assert_eq!(tools.len(), 16);
        mgr.shutdown_all();
        let _ = fs::remove_dir_all(&ws);
    }
}
