pub mod bench_suite;
pub mod directory_adapter;
pub mod mcp_client;
pub mod sqlite_index;

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tauri::{Manager, State};

use bench_suite::{BenchmarkReport, SuiteCatalogEntry};
use directory_adapter::{DataRootInspection, ExportedFileSummary, ResearchWorkspaceInspection};
use mcp_client::{McpEndpointConfig, McpManager};
use sqlite_index::{
    default_app_cache_dir, resolve_partitioned_index_path, ChartWindowResponse, ClockMode,
    IndexImportSummary, IndexInventory, L2FramesResponse, RecentTradesResponse,
    TradeKlinesResponse,
};

const EMBEDDED_CAPABILITIES: &str = include_str!("../resources/aligned_capabilities.json");

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkbenchConfig {
    pub default_data_root: String,
    pub default_workspace_root: String,
    pub default_recorder_bin: String,
    pub default_python_bin: String,
    pub default_research_script: String,
    pub python_resolved_from: String,
    pub recorder_resolved_from: String,
    pub app_cache_dir: String,
    pub benchmarks_dir: String,
    pub platform: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolchainDiagnosticItem {
    pub name: String,
    pub ok: bool,
    pub resolved_path: String,
    pub resolved_from: String,
    pub detail: String,
    pub remediation: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolchainDiagnostics {
    pub ok: bool,
    pub platform: String,
    pub items: Vec<ToolchainDiagnosticItem>,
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

fn load_user_override_config() -> serde_json::Value {
    let candidates = [
        default_home_dir().join(".binance-workbench").join("config.json"),
        default_app_cache_dir().join("config.json"),
    ];
    for p in candidates {
        if p.is_file() {
            if let Ok(raw) = std::fs::read_to_string(&p) {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw) {
                    return v;
                }
            }
        }
    }
    serde_json::Value::Null
}

fn resolve_python_bin(repo_root: &Path, user_cfg: &serde_json::Value) -> (String, String) {
    if let Ok(env_py) = std::env::var("BINANCE_QUANT_PYTHON_BIN") {
        let trimmed = env_py.trim();
        if !trimmed.is_empty() {
            return (trimmed.to_string(), "env:BINANCE_QUANT_PYTHON_BIN".to_string());
        }
    }
    if let Some(cfg_py) = user_cfg.get("python_bin").and_then(|v| v.as_str()) {
        if !cfg_py.trim().is_empty() {
            return (cfg_py.trim().to_string(), "user_config".to_string());
        }
    }

    let venv_candidates = [
        ".venv-nautilus-bmd2",
        ".venv-nautilus-bmd1",
        ".venv313",
        ".venv-nautilus",
        ".venv",
    ];
    for venv in venv_candidates {
        let candidate = if cfg!(windows) {
            repo_root.join(venv).join("Scripts").join("python.exe")
        } else {
            repo_root.join(venv).join("bin").join("python")
        };
        if candidate.is_file() {
            return (
                candidate.to_string_lossy().to_string(),
                format!("repo_venv:{venv}"),
            );
        }
    }

    // Check executable sibling bundled runtime (Windows/macOS packaged app)
    if let Ok(exe) = std::env::current_exe() {
        if let Some(exe_dir) = exe.parent() {
            let bundled = if cfg!(windows) {
                exe_dir.join("resources").join("python").join("python.exe")
            } else {
                exe_dir.join("resources").join("python").join("bin").join("python3")
            };
            if bundled.is_file() {
                return (
                    bundled.to_string_lossy().to_string(),
                    "bundled_resource".to_string(),
                );
            }
        }
    }

    if cfg!(windows) {
        ("python".to_string(), "system_path".to_string())
    } else {
        ("python3".to_string(), "system_path".to_string())
    }
}

fn resolve_recorder_bin(repo_root: &Path, user_cfg: &serde_json::Value) -> (String, String) {
    let rec_bin_name = if cfg!(windows) {
        "binance-data-mcp.exe"
    } else {
        "binance-data-mcp"
    };
    if let Ok(env_rec) = std::env::var("BINANCE_DATA_MCP_BIN") {
        let trimmed = env_rec.trim();
        if !trimmed.is_empty() {
            return (trimmed.to_string(), "env:BINANCE_DATA_MCP_BIN".to_string());
        }
    }
    if let Some(cfg_rec) = user_cfg.get("recorder_bin").and_then(|v| v.as_str()) {
        if !cfg_rec.trim().is_empty() {
            return (cfg_rec.trim().to_string(), "user_config".to_string());
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(exe_dir) = exe.parent() {
            let bundled = exe_dir.join("resources").join(rec_bin_name);
            if bundled.is_file() {
                return (
                    bundled.to_string_lossy().to_string(),
                    "bundled_resource".to_string(),
                );
            }
        }
    }
    let sibling = repo_root
        .parent()
        .unwrap_or(repo_root)
        .join("BinanceMarketDataRecorder")
        .join("mcp")
        .join("bin")
        .join(rec_bin_name);
    (
        sibling.to_string_lossy().to_string(),
        "sibling_recorder_repo".to_string(),
    )
}

#[tauri::command]
fn get_initial_config() -> WorkbenchConfig {
    let repo_root = find_repo_root();
    let home = default_home_dir();
    let user_cfg = load_user_override_config();

    let default_data = std::env::var("BINANCE_MCP_DATA_DIR")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            user_cfg
                .get("data_root")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        })
        .unwrap_or_else(|| home.join("binance-mcp-data").to_string_lossy().to_string());

    let default_ws = std::env::var("BINANCE_RESEARCH_WORKSPACE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            user_cfg
                .get("workspace_root")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        })
        .unwrap_or_else(|| {
            home.join("binance-research-workspace")
                .to_string_lossy()
                .to_string()
        });

    let (rec_bin, rec_from) = resolve_recorder_bin(&repo_root, &user_cfg);
    let (py_bin, py_from) = resolve_python_bin(&repo_root, &user_cfg);
    let cache_dir = default_app_cache_dir();

    WorkbenchConfig {
        default_data_root: default_data,
        default_workspace_root: default_ws,
        default_recorder_bin: rec_bin,
        default_python_bin: py_bin,
        default_research_script: repo_root
            .join("scripts")
            .join("bq_research_mcp.py")
            .to_string_lossy()
            .to_string(),
        python_resolved_from: py_from,
        recorder_resolved_from: rec_from,
        app_cache_dir: cache_dir.to_string_lossy().to_string(),
        benchmarks_dir: bench_suite::benchmarks_root_dir()
            .to_string_lossy()
            .to_string(),
        platform: format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH),
    }
}

#[tauri::command]
fn diagnose_toolchain(
    python_bin: Option<String>,
    recorder_bin: Option<String>,
    research_script: Option<String>,
) -> ToolchainDiagnostics {
    let cfg = get_initial_config();
    let py = python_bin.unwrap_or_else(|| cfg.default_python_bin.clone());
    let rec = recorder_bin.unwrap_or_else(|| cfg.default_recorder_bin.clone());
    let script = research_script.unwrap_or_else(|| cfg.default_research_script.clone());

    let mut items = Vec::new();

    // 1. Python runtime probe
    let py_probe = std::process::Command::new(&py)
        .args([
            "-c",
            "import sys; print(sys.version.split()[0])",
        ])
        .output();
    match py_probe {
        Ok(out) if out.status.success() => {
            let ver = String::from_utf8_lossy(&out.stdout).trim().to_string();
            items.push(ToolchainDiagnosticItem {
                name: "Python 运行时".to_string(),
                ok: true,
                resolved_path: py.clone(),
                resolved_from: cfg.python_resolved_from.clone(),
                detail: format!("Python {ver}"),
                remediation: None,
            });
        }
        Ok(out) => {
            items.push(ToolchainDiagnosticItem {
                name: "Python 运行时".to_string(),
                ok: false,
                resolved_path: py.clone(),
                resolved_from: cfg.python_resolved_from.clone(),
                detail: format!("退出码 {:?}: {}", out.status.code(), String::from_utf8_lossy(&out.stderr).trim()),
                remediation: Some("请设置环境变量 BINANCE_QUANT_PYTHON_BIN 或在工作台配置中指定 .venv313 / .venv-nautilus-bmd1 的 Python 路径。".to_string()),
            });
        }
        Err(e) => {
            items.push(ToolchainDiagnosticItem {
                name: "Python 运行时".to_string(),
                ok: false,
                resolved_path: py.clone(),
                resolved_from: cfg.python_resolved_from.clone(),
                detail: format!("无法启动: {e}"),
                remediation: Some("请设置 BINANCE_QUANT_PYTHON_BIN 指向有效的 Python 3.12/3.13 解释器。".to_string()),
            });
        }
    }

    // 2. Research MCP script check
    let script_ok = Path::new(&script).is_file();
    items.push(ToolchainDiagnosticItem {
        name: "Research MCP 脚本".to_string(),
        ok: script_ok,
        resolved_path: script.clone(),
        resolved_from: "repo_scripts".to_string(),
        detail: if script_ok {
            "脚本存在，可用于研究/回测 MCP 会话".to_string()
        } else {
            "未找到 bq_research_mcp.py".to_string()
        },
        remediation: if script_ok {
            None
        } else {
            Some("请确认 BinanceQuant 仓库路径完整，或在连接配置中指定 scripts/bq_research_mcp.py。".to_string())
        },
    });

    // 3. Recorder MCP binary check
    let rec_ok = Path::new(&rec).is_file();
    items.push(ToolchainDiagnosticItem {
        name: "Recorder MCP 二进制".to_string(),
        ok: rec_ok,
        resolved_path: rec.clone(),
        resolved_from: cfg.recorder_resolved_from.clone(),
        detail: if rec_ok {
            "本地二进制存在，可调用 Recorder MCP 工具".to_string()
        } else {
            "未找到 binance-data-mcp（本地目录只读浏览不受影响）".to_string()
        },
        remediation: if rec_ok {
            None
        } else {
            Some("若需在线拉取或盘口重建，请设置 BINANCE_DATA_MCP_BIN 或构建 BinanceMarketDataRecorder/mcp/bin/binance-data-mcp。".to_string())
        },
    });

    // 4. Isolated cache & benchmark dir check
    items.push(ToolchainDiagnosticItem {
        name: "隔离索引与基准缓存目录".to_string(),
        ok: true,
        resolved_path: cfg.app_cache_dir.clone(),
        resolved_from: "os_cache_dir".to_string(),
        detail: format!("索引与 benchmark 均严格隔离于应用缓存目录（benchmarks: {}）", cfg.benchmarks_dir),
        remediation: None,
    });

    let all_ok = items.iter().all(|i| i.ok);
    ToolchainDiagnostics {
        ok: all_ok,
        platform: cfg.platform,
        items,
    }
}

#[tauri::command]
fn get_aligned_capabilities() -> Result<serde_json::Value, String> {
    serde_json::from_str(EMBEDDED_CAPABILITIES)
        .map_err(|e| format!("Invalid aligned capabilities JSON: {e}"))
}

#[tauri::command]
fn inspect_data_root(path: String, offline: bool) -> Result<DataRootInspection, String> {
    directory_adapter::inspect_data_root(Path::new(&path), offline)
}

#[tauri::command]
fn inspect_exported_file(path: String) -> Result<ExportedFileSummary, String> {
    directory_adapter::inspect_exported_file(Path::new(&path))
}

#[tauri::command]
fn inspect_research_workspace(path: String) -> Result<ResearchWorkspaceInspection, String> {
    directory_adapter::inspect_research_workspace(Path::new(&path))
}

#[tauri::command]
fn import_real_files_to_index(
    data_root: String,
    revision_id: Option<String>,
    file_paths: Vec<String>,
    market_override: Option<String>,
    symbol_override: Option<String>,
    append_existing: Option<bool>,
) -> Result<IndexImportSummary, String> {
    let idx_path = resolve_partitioned_index_path(
        &default_app_cache_dir(),
        Path::new(&data_root),
        revision_id.as_deref(),
    );
    let paths: Vec<PathBuf> = file_paths.into_iter().map(PathBuf::from).collect();
    sqlite_index::import_real_files_atomic(
        &idx_path,
        &paths,
        market_override.as_deref(),
        symbol_override.as_deref(),
        append_existing.unwrap_or(false),
    )
}

#[tauri::command]
fn inspect_index_inventory(
    data_root: String,
    revision_id: Option<String>,
) -> Result<IndexInventory, String> {
    let idx_path = resolve_partitioned_index_path(
        &default_app_cache_dir(),
        Path::new(&data_root),
        revision_id.as_deref(),
    );
    sqlite_index::inspect_index_inventory(&idx_path)
}

#[tauri::command]
#[allow(clippy::too_many_arguments)]
fn query_chart_window(
    data_root: String,
    revision_id: Option<String>,
    market: String,
    symbol: String,
    start_ns: Option<String>,
    end_ns: Option<String>,
    max_buckets: Option<usize>,
    clock_mode: Option<String>,
    visible_cutoff_ns: Option<String>,
) -> Result<ChartWindowResponse, String> {
    let idx_path = resolve_partitioned_index_path(
        &default_app_cache_dir(),
        Path::new(&data_root),
        revision_id.as_deref(),
    );
    let s_ns = start_ns.and_then(|s| s.parse::<i64>().ok());
    let e_ns = end_ns.and_then(|s| s.parse::<i64>().ok());
    let cut_ns = visible_cutoff_ns.and_then(|s| s.parse::<i64>().ok());
    sqlite_index::query_chart_window(
        &idx_path,
        &market,
        &symbol,
        s_ns,
        e_ns,
        max_buckets.unwrap_or(480),
        ClockMode::parse(clock_mode.as_deref()),
        cut_ns,
    )
}

#[tauri::command]
#[allow(clippy::too_many_arguments)]
fn query_trade_klines(
    data_root: String,
    revision_id: Option<String>,
    market: String,
    symbol: String,
    interval_ns: Option<String>,
    start_ns: Option<String>,
    end_ns: Option<String>,
    clock_mode: Option<String>,
    visible_cutoff_ns: Option<String>,
) -> Result<TradeKlinesResponse, String> {
    let idx_path = resolve_partitioned_index_path(
        &default_app_cache_dir(),
        Path::new(&data_root),
        revision_id.as_deref(),
    );
    let bar_ns = interval_ns
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(60_000_000_000);
    let s_ns = start_ns.and_then(|s| s.parse::<i64>().ok());
    let e_ns = end_ns.and_then(|s| s.parse::<i64>().ok());
    let cut_ns = visible_cutoff_ns.and_then(|s| s.parse::<i64>().ok());
    sqlite_index::query_trade_klines(
        &idx_path,
        &market,
        &symbol,
        bar_ns,
        s_ns,
        e_ns,
        ClockMode::parse(clock_mode.as_deref()),
        cut_ns,
    )
}

#[tauri::command]
#[allow(clippy::too_many_arguments)]
fn query_l2_frames(
    data_root: String,
    revision_id: Option<String>,
    market: String,
    symbol: String,
    start_ns: Option<String>,
    end_ns: Option<String>,
    clock_mode: Option<String>,
    visible_cutoff_ns: Option<String>,
    limit: Option<usize>,
) -> Result<L2FramesResponse, String> {
    let idx_path = resolve_partitioned_index_path(
        &default_app_cache_dir(),
        Path::new(&data_root),
        revision_id.as_deref(),
    );
    let s_ns = start_ns.and_then(|s| s.parse::<i64>().ok());
    let e_ns = end_ns.and_then(|s| s.parse::<i64>().ok());
    let cut_ns = visible_cutoff_ns.and_then(|s| s.parse::<i64>().ok());
    sqlite_index::query_l2_frames(
        &idx_path,
        &market,
        &symbol,
        s_ns,
        e_ns,
        ClockMode::parse(clock_mode.as_deref()),
        cut_ns,
        limit.unwrap_or(500),
    )
}

#[tauri::command]
fn query_recent_trades(
    data_root: String,
    revision_id: Option<String>,
    market: String,
    symbol: String,
    clock_mode: Option<String>,
    visible_cutoff_ns: Option<String>,
    limit: Option<usize>,
) -> Result<RecentTradesResponse, String> {
    let idx_path = resolve_partitioned_index_path(
        &default_app_cache_dir(),
        Path::new(&data_root),
        revision_id.as_deref(),
    );
    let cut_ns = visible_cutoff_ns.and_then(|s| s.parse::<i64>().ok());
    sqlite_index::query_recent_trades(
        &idx_path,
        &market,
        &symbol,
        ClockMode::parse(clock_mode.as_deref()),
        cut_ns,
        limit.unwrap_or(40),
    )
}

#[tauri::command]
fn list_benchmark_suites() -> Vec<SuiteCatalogEntry> {
    bench_suite::list_suites()
}

/// Strictly isolated benchmark command: writes ONLY under `<os_cache_dir>/BinanceResearchWorkbench/benchmarks/<run-id>/`.
/// Never accepts a writable business workspace or data root path.
#[tauri::command]
fn run_isolated_benchmark(
    suite: String,
    readonly_input: Option<String>,
    rows_override: Option<usize>,
    seed_override: Option<u64>,
) -> Result<BenchmarkReport, String> {
    let input_pb = readonly_input
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);
    bench_suite::run_suite(&suite, input_pb.as_deref(), rows_override, seed_override)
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
    let (res, _prov) = manager.call_rpc_with_provenance(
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
            diagnose_toolchain,
            get_aligned_capabilities,
            inspect_data_root,
            inspect_exported_file,
            inspect_research_workspace,
            import_real_files_to_index,
            inspect_index_inventory,
            query_chart_window,
            query_trade_klines,
            query_l2_frames,
            query_recent_trades,
            list_benchmark_suites,
            run_isolated_benchmark,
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
    use std::collections::BTreeMap;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn tmp_dir(prefix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let p = std::env::temp_dir().join(format!("{prefix}_{}_{nanos}", std::process::id()));
        fs::create_dir_all(&p).unwrap();
        p
    }

    fn fingerprint_dir(dir: &Path) -> BTreeMap<String, (u64, String)> {
        let mut map = BTreeMap::new();
        fn walk(base: &Path, cur: &Path, out: &mut BTreeMap<String, (u64, String)>) {
            if let Ok(rd) = fs::read_dir(cur) {
                for ent in rd.flatten() {
                    let p = ent.path();
                    if p.is_dir() {
                        walk(base, &p, out);
                    } else if p.is_file() {
                        let rel = p
                            .strip_prefix(base)
                            .unwrap_or(&p)
                            .to_string_lossy()
                            .to_string();
                        let bytes = fs::read(&p).unwrap_or_default();
                        let sha = hex::encode(Sha256::digest(&bytes));
                        out.insert(rel, (bytes.len() as u64, sha));
                    }
                }
            }
        }
        walk(dir, dir, &mut map);
        map
    }

    #[test]
    fn test_go_sha16_cache_byte_sha256_and_same_length_tamper_rejected() {
        // Unicode + space directory path + 5 denominators + same-length corruption catch
        let root = tmp_dir("wb 测 试");
        let rec = root.join("recorder");
        let chunk_ok_id = "019ab999-0000-7000-8000-000000000001";
        let chunk_bad_id = "019ab999-0000-7000-8000-000000000002";

        // Chunk 1: valid Zstd magic + matching SHA-256
        let raw_ok_rel = format!("spot/BTCUSDT/book_ticker/2026-11-30/{chunk_ok_id}.raw.zst");
        let raw_ok_file = rec.join("storage").join("s1").join(&raw_ok_rel);
        fs::create_dir_all(raw_ok_file.parent().unwrap()).unwrap();
        let mut raw_ok_bytes = vec![0x28u8, 0xB5, 0x2F, 0xFD];
        raw_ok_bytes.extend_from_slice(b"AAAA_valid_zstd_payload");
        fs::write(&raw_ok_file, &raw_ok_bytes).unwrap();
        let ok_sha_hex = hex::encode(Sha256::digest(&raw_ok_bytes));
        fs::write(format!("{}.sha256", raw_ok_file.to_string_lossy()), r#"{"ok":true}"#).unwrap();

        // Chunk 2: SAME LENGTH as stored_bytes, sidecar exists, but payload corrupted (AAAA -> BBBB)!
        let raw_bad_rel = format!("spot/BTCUSDT/book_ticker/2026-11-30/{chunk_bad_id}.raw.zst");
        let raw_bad_file = rec.join("storage").join("s1").join(&raw_bad_rel);
        let mut orig_bad_bytes = vec![0x28u8, 0xB5, 0x2F, 0xFD];
        orig_bad_bytes.extend_from_slice(b"AAAA_same_length_data!!");
        let expected_bad_sha = hex::encode(Sha256::digest(&orig_bad_bytes));
        let mut tampered_bytes = vec![0x28u8, 0xB5, 0x2F, 0xFD];
        tampered_bytes.extend_from_slice(b"BBBB_same_length_data!!");
        assert_eq!(orig_bad_bytes.len(), tampered_bytes.len());
        fs::write(&raw_bad_file, &tampered_bytes).unwrap();
        fs::write(format!("{}.sha256", raw_bad_file.to_string_lossy()), r#"{"ok":true}"#).unwrap();

        // Incomplete .partial file that MUST be ignored
        fs::write(rec.join("storage").join("s1").join("incomplete.raw.zst.partial"), b"partial").unwrap();

        let line1 = serde_json::json!({
            "chunk_id": chunk_ok_id,
            "market": "spot",
            "symbol": "BTCUSDT",
            "stream": "book_ticker",
            "storage_id": "s1",
            "target_relative_path": raw_ok_rel,
            "stored_sha256": ok_sha_hex,
            "stored_bytes": raw_ok_bytes.len(),
            "ready": true,
            "gap": false,
            "receive_time_utc_range_ns": {"min": 1795800000000000000i64, "max": 1795800005000000000i64}
        });
        let line2 = serde_json::json!({
            "chunk_id": chunk_bad_id,
            "market": "spot",
            "symbol": "BTCUSDT",
            "stream": "book_ticker",
            "storage_id": "s1",
            "target_relative_path": raw_bad_rel,
            "stored_sha256": expected_bad_sha,
            "stored_bytes": orig_bad_bytes.len(),
            "ready": true,
            "gap": false,
            "receive_time_utc_range_ns": {"min": 1795800005000000000i64, "max": 1795800010000000000i64}
        });
        let chunks_bytes = format!("{line1}\n{line2}\n").into_bytes();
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
        fs::write(
            rec.join("revisions").join("rev-unicode-1").join("manifest.json"),
            &m_bytes,
        )
        .unwrap();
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
        assert_eq!(insp.status, "DEGRADED", "Corrupted chunk must mark inspection DEGRADED");
        assert!(insp.manifest_sha_verified);
        assert_eq!(insp.indexed_chunks_total, 2);
        assert_eq!(insp.locally_cached_raw_total, 2);
        assert_eq!(insp.verified_chunks_total, 1, "Same-length corrupted chunk MUST fail verification!");
        assert_eq!(insp.decoded_chunks_total, 1);
        assert_eq!(insp.corrupted_chunks_total, 1);
        assert_eq!(insp.partial_files_ignored, 1);
        assert_eq!(insp.remote_paths_blocked_offline, 1);

        // Missing manifest_sha256 in latest.json MUST yield manifest_sha_verified = false
        fs::write(
            rec.join("latest.json"),
            serde_json::json!({
                "revision_id": "rev-unicode-1",
                "manifest_rel_path": "revisions/rev-unicode-1/manifest.json"
            })
            .to_string(),
        )
        .unwrap();
        let insp_no_sha = directory_adapter::inspect_data_root(&root, true).unwrap();
        assert!(!insp_no_sha.manifest_sha_verified);

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn test_sqlite_exact_half_open_ohlc_and_100ms_rollup_boundary_parity() {
        let root = tmp_dir("wb_exact_parity");
        let db_path = root.join("exact_v2.sqlite3");

        // 1. Doc 17 exact 3-row raw check: [100, 104, 103] -> open=100, high=104, low=100, close=103, avg=102.3333, volume=0, real source
        let jsonl = root.join("three_quotes.jsonl");
        let base_ns: i64 = 1_795_800_000_000_000_000;
        fs::write(
            &jsonl,
            format!(
                "{{\"event_type\":\"BookTickerEvent\",\"market\":\"SPOT\",\"symbol\":\"BTCUSDT\",\"ts_recv_ns\":{},\"ts_event_ns\":{},\"best_bid\":99.5,\"best_ask\":100.5,\"mid\":100.0,\"source\":\"vision_custom\"}}\n\
                 {{\"event_type\":\"BookTickerEvent\",\"market\":\"SPOT\",\"symbol\":\"BTCUSDT\",\"ts_recv_ns\":{},\"ts_event_ns\":{},\"best_bid\":103.5,\"best_ask\":104.5,\"mid\":104.0,\"source\":\"vision_custom\"}}\n\
                 {{\"event_type\":\"BookTickerEvent\",\"market\":\"SPOT\",\"symbol\":\"BTCUSDT\",\"ts_recv_ns\":{},\"ts_event_ns\":{},\"best_bid\":102.5,\"best_ask\":103.5,\"mid\":103.0,\"source\":\"vision_custom\"}}\n",
                base_ns, base_ns - 5_000_000,
                base_ns + 1_000_000, base_ns - 4_000_000,
                base_ns + 2_000_000, base_ns - 3_000_000,
            ),
        )
        .unwrap();
        sqlite_index::import_real_files_atomic(&db_path, &[jsonl], None, None, false).unwrap();

        let res = sqlite_index::query_chart_window(
            &db_path,
            "SPOT",
            "BTCUSDT",
            Some(base_ns),
            Some(base_ns + 10_000_000),
            32,
            ClockMode::StrategyVisible,
            None,
        )
        .unwrap();
        assert_eq!(res.status, "OK");
        assert_eq!(res.track_kind, "quote_mid");
        assert_eq!(res.total_rows_in_window, 3);
        let open = res.points.first().unwrap().open;
        let close = res.points.last().unwrap().close;
        let high = res.points.iter().map(|p| p.high).fold(f64::NEG_INFINITY, f64::max);
        let low = res.points.iter().map(|p| p.low).fold(f64::INFINITY, f64::min);
        assert!((open - 100.0).abs() < 1e-9);
        assert!((high - 104.0).abs() < 1e-9);
        assert!((low - 100.0).abs() < 1e-9);
        assert!((close - 103.0).abs() < 1e-9);
        assert!(res.points.iter().all(|p| p.source == "vision_custom" && p.volume == 0.0));

        // 2. Prefix cutoff test: visible_cutoff_ns = base_ns + 1_000_000 MUST hide the 3rd row (103.0)!
        let cut_res = sqlite_index::query_chart_window(
            &db_path,
            "SPOT",
            "BTCUSDT",
            None,
            None,
            32,
            ClockMode::StrategyVisible,
            Some(base_ns + 1_000_000),
        )
        .unwrap();
        assert_eq!(cut_res.total_rows_in_window, 2);
        assert!((cut_res.points.last().unwrap().close - 104.0).abs() < 1e-9);

        // 3. Exchange diagnostic clock test: shifted by -5ms
        let exch_res = sqlite_index::query_chart_window(
            &db_path,
            "SPOT",
            "BTCUSDT",
            None,
            None,
            32,
            ClockMode::ExchangeDiagnostic,
            None,
        )
        .unwrap();
        assert_eq!(exch_res.clock_mode, "exchange_diagnostic");
        assert_eq!(exch_res.t0_ns, (base_ns - 5_000_000).to_string());

        // 4. Doc 17 100ms rollup boundary parity suite (isolated)
        let parity_rep = bench_suite::run_suite("query_window_boundary_parity", None, None, Some(42)).unwrap();
        assert!(
            parity_rep.semantic_verified,
            "Boundary parity failed: {:?}",
            parity_rep.semantic_checks
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn test_empty_directory_zero_rows_and_legacy_v1_rejected() {
        let root = tmp_dir("wb_empty_and_legacy");

        // 1. Inspecting empty directory produces 0 chunks, 0 exported files
        let empty_dir = root.join("empty_data");
        fs::create_dir_all(&empty_dir).unwrap();
        let insp = directory_adapter::inspect_data_root(&empty_dir, true).unwrap();
        assert_eq!(insp.indexed_chunks_total, 0);
        assert_eq!(insp.verified_chunks_total, 0);
        assert!(insp.exported_files.is_empty());

        // 2. Querying missing index returns EMPTY with 0 rows (never generates synthetic rows!)
        let idx_missing = root.join("missing.sqlite3");
        let cw = sqlite_index::query_chart_window(
            &idx_missing,
            "USD_M",
            "BTCUSDT",
            None,
            None,
            120,
            ClockMode::StrategyVisible,
            None,
        )
        .unwrap();
        assert_eq!(cw.status, "EMPTY");
        assert_eq!(cw.total_rows_in_window, 0);
        assert!(cw.points.is_empty());

        // 3. Legacy v1 index (with replay_ticks table and no index_meta) MUST be rejected!
        let legacy_db = root.join("workbench_index.sqlite3");
        {
            let conn = rusqlite::Connection::open(&legacy_db).unwrap();
            conn.execute_batch(
                "CREATE TABLE replay_ticks (market TEXT, symbol TEXT, ts_ns INTEGER, bid REAL, ask REAL, mid REAL);",
            )
            .unwrap();
        }
        let leg_res = sqlite_index::query_chart_window(
            &legacy_db,
            "SPOT",
            "BTCUSDT",
            None,
            None,
            120,
            ClockMode::StrategyVisible,
            None,
        )
        .unwrap();
        assert_eq!(leg_res.status, "LEGACY_REBUILD_REQUIRED");
        assert!(leg_res.points.is_empty());

        // 4. Workspace inspection warns about legacy index
        let ws_insp = directory_adapter::inspect_research_workspace(&root).unwrap();
        assert!(ws_insp.legacy_index_warning.is_some());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn test_real_recorder_jsonl_l2_and_trades_exact_counts() {
        let root = tmp_dir("wb_real_jsonl");
        let db_path = root.join("real_index.sqlite3");

        // Self-contained deduplication + L2 test
        let sample_l2 = root.join("orderbook_sample.jsonl");
        fs::write(
            &sample_l2,
            r#"{"symbol":"BTCUSDT","market":"um_perpetual","receive_time_utc_ns":"1794729600106411696","update_id":"12120964188423","mid_price":"63980.05","spread":"0.1","top_10_depth_imbalance":"-0.40789","top_k":10,"bids":[["63980","1.232"],["63979.8","0.001"]],"asks":[["63980.1","2.732"],["63980.6","0.002"]],"state":"SYNCHRONIZED","source":"recorder","source_chunk_id":"fb85412d"}"#,
        )
        .unwrap();
        let sample_tr = root.join("trades_sample.jsonl");
        // Intentionally duplicate agg_trade_id 1001 to verify deduplication!
        fs::write(
            &sample_tr,
            "{\"record_type\":\"agg_trade\",\"symbol\":\"BTCUSDT\",\"trade_time_utc_ns\":\"1794752640430000000\",\"receive_time_utc_ns\":\"1794752640584209991\",\"agg_trade_id\":\"1001\",\"price\":\"65349.10\",\"quantity\":\"0.500\",\"buyer_is_maker\":false,\"source\":\"recorder\"}\n\
             {\"record_type\":\"agg_trade\",\"symbol\":\"BTCUSDT\",\"trade_time_utc_ns\":\"1794752640430000000\",\"receive_time_utc_ns\":\"1794752640584209991\",\"agg_trade_id\":\"1001\",\"price\":\"65349.10\",\"quantity\":\"0.500\",\"buyer_is_maker\":false,\"source\":\"recorder\"}\n\
             {\"record_type\":\"agg_trade\",\"symbol\":\"BTCUSDT\",\"trade_time_utc_ns\":\"1794752645000000000\",\"receive_time_utc_ns\":\"1794752645100000000\",\"agg_trade_id\":\"1002\",\"price\":\"65360.00\",\"quantity\":\"1.250\",\"buyer_is_maker\":true,\"source\":\"recorder\"}\n",
        )
        .unwrap();

        let sum = sqlite_index::import_real_files_atomic(
            &db_path,
            &[sample_l2, sample_tr],
            None,
            None,
            false,
        )
        .unwrap();
        assert_eq!(sum.l2_frames_inserted, 1);
        assert_eq!(sum.trades_inserted, 2);
        assert_eq!(sum.trades_deduplicated, 1);

        let klines = sqlite_index::query_trade_klines(
            &db_path,
            "USD_M",
            "BTCUSDT",
            60_000_000_000,
            None,
            None,
            ClockMode::StrategyVisible,
            None,
        )
        .unwrap();
        assert_eq!(klines.returned_bars, 1);
        assert!((klines.total_volume - 1.75).abs() < 1e-9);
        assert!((klines.bars[0].open - 65349.10).abs() < 1e-9);
        assert!((klines.bars[0].close - 65360.00).abs() < 1e-9);

        // If real ~/binance-mcp-data/results/ archive exists on this machine, verify exact real numbers!
        let results_dir = default_home_dir().join("binance-mcp-data").join("results");
        let real_l2 = results_dir.join("orderbook_recorder_20261115T152913Z_4feb3e52.jsonl");
        let real_tr = results_dir.join("trades_liq_recorder_20261115T154752Z_ac8c5176.jsonl");
        if real_l2.is_file() && real_tr.is_file() {
            let real_db = root.join("real_archive.sqlite3");
            let rsum = sqlite_index::import_real_files_atomic(
                &real_db,
                &[real_l2, real_tr],
                None,
                None,
                false,
            )
            .unwrap();
            assert_eq!(rsum.l2_frames_inserted, 279);
            assert_eq!(rsum.trades_inserted, 163_566);

            let l2 = sqlite_index::query_l2_frames(
                &real_db,
                "USD_M",
                "BTCUSDT",
                None,
                None,
                ClockMode::StrategyVisible,
                None,
                500,
            )
            .unwrap();
            assert_eq!(l2.total_frames_in_window, 279);
            assert!((l2.frames[0].best_bid - 63980.0).abs() < 1e-9);
            assert!((l2.frames[0].bids[0][1] - 1.232).abs() < 1e-9);
            assert!((l2.frames[0].best_ask - 63980.1).abs() < 1e-9);
            assert!((l2.frames[0].asks[0][1] - 2.732).abs() < 1e-9);
            assert_eq!(l2.frames[0].update_id, "12120964188423");

            let rklines = sqlite_index::query_trade_klines(
                &real_db,
                "USD_M",
                "BTCUSDT",
                60_000_000_000,
                None,
                None,
                ClockMode::ExchangeDiagnostic,
                None,
            )
            .unwrap();
            assert_eq!(rklines.returned_bars, 60);
            assert!((rklines.total_volume - 13_982.793).abs() < 0.01);
            println!(
                "REAL_ARCHIVE_VERIFIED l2_frames={} trades={} klines_1m={} vol_btc={:.3}",
                l2.total_frames_in_window, rsum.trades_inserted, rklines.returned_bars, rklines.total_volume
            );
        }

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
            "REAL_CACHE_INSPECTION rev={:?} manifest_sha_ok={} partitions={} indexed={} cached={} verified={} decoded={} bridgeable={} corrupted={} exported_files={}",
            insp.revision_id,
            insp.manifest_sha_verified,
            insp.partitions_total,
            insp.indexed_chunks_total,
            insp.locally_cached_raw_total,
            insp.verified_chunks_total,
            insp.decoded_chunks_total,
            insp.book_bridgeable_chunks_total,
            insp.corrupted_chunks_total,
            insp.exported_files.len(),
        );
        assert_eq!(insp.status, "OK");
        assert!(insp.indexed_chunks_total > 0);
        assert!(insp.verified_chunks_total <= insp.locally_cached_raw_total);
        assert!(insp.decoded_chunks_total <= insp.verified_chunks_total);
    }

    #[test]
    fn test_stdio_mcp_workspace_switch_a_b_a_isolation() {
        let cfg = get_initial_config();
        let script = PathBuf::from(&cfg.default_research_script);
        if !script.is_file() {
            return;
        }
        let ws_a = tmp_dir("wb_mcp_ws_a");
        let ws_b = tmp_dir("wb_mcp_ws_b");
        let mgr = McpManager::default();

        let make_ep = |ws: &Path| McpEndpointConfig {
            command: cfg.default_python_bin.clone(),
            args: vec![
                cfg.default_research_script.clone(),
                "--workspace".to_string(),
                ws.to_string_lossy().to_string(),
            ],
            env: HashMap::new(),
        };

        let ep_a = make_ep(&ws_a);
        let ep_b = make_ep(&ws_b);

        // Register experiment in Workspace A using the SAME logical role "research"
        let (res_a, prov_a) = mgr
            .call_rpc_with_provenance(
                "research",
                &ep_a,
                "tools/call",
                serde_json::json!({
                    "name": "register_experiment",
                    "arguments": {"hypothesis": "ws A isolation test", "candidate_name": "neutral_bbo_imbalance_v1"}
                }),
            )
            .unwrap();
        assert_eq!(
            res_a.pointer("/structuredContent/status").and_then(|v| v.as_str()),
            Some("OK"),
            "register_experiment A failed: {res_a}"
        );

        // Switch to Workspace B using the SAME logical role "research"
        let (res_b, prov_b) = mgr
            .call_rpc_with_provenance(
                "research",
                &ep_b,
                "tools/call",
                serde_json::json!({
                    "name": "register_experiment",
                    "arguments": {"hypothesis": "ws B isolation test", "candidate_name": "neutral_bbo_imbalance_v1"}
                }),
            )
            .unwrap();
        assert_eq!(
            res_b.pointer("/structuredContent/status").and_then(|v| v.as_str()),
            Some("OK"),
            "register_experiment B failed: {res_b}"
        );
        assert_ne!(
            prov_a.session_key, prov_b.session_key,
            "Session keys for A and B MUST differ!"
        );

        // Switch back to Workspace A and list experiments
        let (_res_a2, prov_a2) = mgr
            .call_rpc_with_provenance("research", &ep_a, "tools/list", serde_json::json!({}))
            .unwrap();
        assert_eq!(prov_a.session_key, prov_a2.session_key);

        // Verify on disk: A has exactly 1 experiment, B has exactly 1 experiment (ZERO cross-workspace pollution!)
        let insp_a = directory_adapter::inspect_research_workspace(&ws_a).unwrap();
        let insp_b = directory_adapter::inspect_research_workspace(&ws_b).unwrap();
        assert_eq!(insp_a.experiments_count, 1, "Workspace A must have exactly 1 experiment");
        assert_eq!(insp_b.experiments_count, 1, "Workspace B must have exactly 1 experiment");

        mgr.shutdown_all();
        let _ = fs::remove_dir_all(&ws_a);
        let _ = fs::remove_dir_all(&ws_b);
    }

    #[test]
    fn test_benchmark_isolation_and_concurrent_misuse_never_touches_business_dirs() {
        let business_data = tmp_dir("wb_biz_data");
        let business_ws = tmp_dir("wb_biz_ws");
        fs::write(business_data.join("sentinel.jsonl"), "{\"ok\":true}\n").unwrap();
        fs::write(business_ws.join("active_selection.json"), "{\"active_experiment_id\":\"exp_keep\",\"revision\":1}\n").unwrap();

        let fp_data_before = fingerprint_dir(&business_data);
        let fp_ws_before = fingerprint_dir(&business_ws);

        // Run normal read-only inspection + two concurrent isolated benchmarks
        let _ = directory_adapter::inspect_data_root(&business_data, true).unwrap();
        let _ = directory_adapter::inspect_research_workspace(&business_ws).unwrap();

        let h1 = std::thread::spawn(|| {
            bench_suite::run_suite("chunk_sha256_throughput", None, None, Some(101)).unwrap()
        });
        let h2 = std::thread::spawn(|| {
            bench_suite::run_suite("query_window_boundary_parity", None, None, Some(202)).unwrap()
        });
        let r1 = h1.join().unwrap();
        let r2 = h2.join().unwrap();
        assert!(r1.semantic_verified);
        assert!(r2.semantic_verified);
        assert_ne!(r1.isolation_dir, r2.isolation_dir);

        // Business directories MUST be 100% byte-identical!
        let fp_data_after = fingerprint_dir(&business_data);
        let fp_ws_after = fingerprint_dir(&business_ws);
        assert_eq!(fp_data_before, fp_data_after, "Benchmark or inspect mutated business data dir!");
        assert_eq!(fp_ws_before, fp_ws_after, "Benchmark or inspect mutated business workspace dir!");
        assert!(!business_ws.join("workbench_index.sqlite3").exists());
        assert!(!business_ws.join("workbench_bench_1m.sqlite3").exists());

        let _ = fs::remove_dir_all(&business_data);
        let _ = fs::remove_dir_all(&business_ws);
    }
}
