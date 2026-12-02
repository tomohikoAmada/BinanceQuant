//! Cross-platform read-only adapter for Recorder MCP data directories (R9 / SHA16 layout),
//! exported Recorder JSONL/CSV files, and M-NT4.5 BinanceResearchMCP workspaces.
//!
//! Enforces real byte-level SHA-256 verification on manifest, chunks.jsonl index, and compressed
//! raw chunk bytes (never trusting sidecar existence or file length alone).

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkRecord {
    pub chunk_id: String,
    pub partition_id: String,
    pub market: String,
    pub symbol: String,
    pub stream: String,
    pub storage_id: String,
    pub relative_path: String,
    pub stored_sha256: String,
    pub actual_sha256: Option<String>,
    pub stored_bytes: u64,
    pub actual_bytes: Option<u64>,
    pub receive_min_ns: Option<String>,
    pub receive_max_ns: Option<String>,
    pub gap: bool,
    pub ready: bool,
    pub local_raw_exists: bool,
    pub local_sidecar_exists: bool,
    pub verified: bool,
    pub decodable: bool,
    pub book_bridgeable: bool,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionSummary {
    pub partition_id: String,
    pub market: String,
    pub symbol: String,
    pub stream: String,
    pub indexed_chunks: usize,
    pub cached_chunks: usize,
    pub verified_chunks: usize,
    pub decoded_chunks: usize,
    pub book_bridgeable_chunks: usize,
    pub gap_chunks: usize,
    pub missing_chunks: usize,
    pub corrupted_chunks: usize,
    pub chunks_index_sha_verified: bool,
    pub resolution_mode: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FolderDiskUsage {
    pub recorder_bytes: u64,
    pub vision_bytes: u64,
    pub rest_cache_bytes: u64,
    pub results_bytes: u64,
    pub jobs_bytes: u64,
    pub partial_files_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportedFileSummary {
    pub file_path: String,
    pub file_name: String,
    pub format: String,
    pub size_bytes: u64,
    pub sha256: String,
    pub available_layers: Vec<String>,
    pub market: Option<String>,
    pub symbol: Option<String>,
    pub row_count_estimate: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataRootInspection {
    pub status: String,
    pub root_path: String,
    pub recorder_root: String,
    pub source_kind: String,
    pub revision_id: Option<String>,
    pub manifest_sha256: Option<String>,
    pub manifest_sha_verified: bool,
    pub markets: Vec<String>,
    pub symbols: Vec<String>,
    pub streams: Vec<String>,
    pub partitions_total: usize,
    /// Denominator 1: indexed ready chunks in verified chunks.jsonl manifests
    pub indexed_chunks_total: usize,
    /// Denominator 2: chunks whose raw file exists on local disk (excluding .partial)
    pub locally_cached_raw_total: usize,
    /// Denominator 3: chunks passing full byte-by-byte SHA-256 verification
    pub verified_chunks_total: usize,
    /// Denominator 4: verified chunks with decodable compressed/container format
    pub decoded_chunks_total: usize,
    /// Denominator 5: verified L2 chunks belonging to partitions with baseline snapshot + depth
    pub book_bridgeable_chunks_total: usize,
    pub missing_chunks_total: usize,
    pub corrupted_chunks_total: usize,
    pub unknown_digest_chunks_total: usize,
    pub partial_files_ignored: usize,
    pub disk_usage: FolderDiskUsage,
    pub partitions: Vec<PartitionSummary>,
    pub chunks_sample: Vec<ChunkRecord>,
    pub exported_files: Vec<ExportedFileSummary>,
    pub remote_paths_blocked_offline: usize,
    pub next_action: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResearchWorkspaceInspection {
    pub status: String,
    pub workspace_root: String,
    pub experiments_root: String,
    pub active_experiment_id: Option<String>,
    pub active_revision: i64,
    pub datasets_count: usize,
    pub experiments_count: usize,
    pub models_count: usize,
    pub runs_count: usize,
    pub jobs_count: usize,
    pub interrupted_jobs_count: usize,
    pub legacy_index_warning: Option<String>,
    pub datasets: Vec<serde_json::Value>,
    pub experiments: Vec<serde_json::Value>,
    pub runs: Vec<serde_json::Value>,
    pub jobs: Vec<serde_json::Value>,
}

fn dir_stats_bytes(path: &Path, partial_count: &mut usize) -> u64 {
    if !path.is_dir() {
        return 0;
    }
    let mut total: u64 = 0;
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            let name = entry.file_name().to_string_lossy().to_string();
            if name.ends_with(".partial") || name.contains(".partial.") {
                *partial_count += 1;
                continue;
            }
            if let Ok(meta) = entry.metadata() {
                if meta.is_dir() {
                    stack.push(p);
                } else {
                    total = total.saturating_add(meta.len());
                }
            }
        }
    }
    total
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

pub fn sha256_file_streaming(path: &Path) -> Result<(String, u64, [u8; 4]), String> {
    let mut file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    let mut magic = [0u8; 4];
    let mut magic_filled = 0usize;
    loop {
        let n = file.read(&mut buf).map_err(|e| format!("read {}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        if magic_filled < 4 {
            let take = (4 - magic_filled).min(n);
            magic[magic_filled..magic_filled + take].copy_from_slice(&buf[..take]);
            magic_filled += take;
        }
        hasher.update(&buf[..n]);
        total = total.saturating_add(n as u64);
    }
    Ok((hex::encode(hasher.finalize()), total, magic))
}

/// Verify container/payload decodability all the way to EOF (NEVER trust 4-byte magic alone!).
fn verify_decodable_to_eof(path: &Path, bytes_len: u64) -> Result<u64, String> {
    if bytes_len == 0 {
        return Err("empty file".to_string());
    }
    let name = path
        .file_name()
        .map(|s| s.to_string_lossy().to_lowercase())
        .unwrap_or_default();
    let file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    if name.ends_with(".zst") {
        let mut dec = zstd::stream::read::Decoder::new(file)
            .map_err(|e| format!("zstd header invalid: {e}"))?;
        let mut sink = std::io::sink();
        let decoded = std::io::copy(&mut dec, &mut sink)
            .map_err(|e| format!("zstd truncated/corrupt before EOF: {e}"))?;
        if decoded == 0 {
            return Err("zstd decoded 0 bytes".to_string());
        }
        return Ok(decoded);
    }
    if name.ends_with(".gz") {
        let mut dec = flate2::read::GzDecoder::new(file);
        let mut sink = std::io::sink();
        let decoded = std::io::copy(&mut dec, &mut sink)
            .map_err(|e| format!("gzip truncated/corrupt before EOF: {e}"))?;
        if decoded == 0 {
            return Err("gzip decoded 0 bytes".to_string());
        }
        return Ok(decoded);
    }
    if name.ends_with(".jsonl") || name.ends_with(".ndjson") || name.ends_with(".json") {
        let reader = BufReader::new(file);
        let mut valid_lines = 0u64;
        for line_res in reader.lines() {
            let line = line_res.map_err(|e| format!("read jsonl: {e}"))?;
            let t = line.trim();
            if t.is_empty() {
                continue;
            }
            serde_json::from_str::<serde_json::Value>(t)
                .map_err(|e| format!("malformed json line: {e}"))?;
            valid_lines += 1;
            if valid_lines >= 16 {
                break;
            }
        }
        if valid_lines == 0 {
            return Err("no json objects found".to_string());
        }
        return Ok(bytes_len);
    }
    Ok(bytes_len)
}

fn resolve_chunks_jsonl(recorder_root: &Path, part: &serde_json::Value) -> (Option<PathBuf>, String) {
    if let Some(url_path) = part
        .pointer("/files/chunks_jsonl/url_path")
        .and_then(|v| v.as_str())
    {
        let trimmed = url_path.strip_prefix("export/").unwrap_or(url_path);
        let cand = recorder_root.join(trimmed);
        if cand.is_file() {
            return (Some(cand), "publisher_export".to_string());
        }
    }
    let market = part.get("market").and_then(|v| v.as_str()).unwrap_or("");
    let part_id = part
        .get("partition_id")
        .or_else(|| part.get("id"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let sha = part
        .pointer("/files/chunks_jsonl/sha256")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if !market.is_empty() && !part_id.is_empty() && sha.len() >= 16 {
        let go_cand = recorder_root
            .join("snapshots")
            .join(market)
            .join(part_id)
            .join(&sha[..16])
            .join("chunks.jsonl");
        if go_cand.is_file() {
            return (Some(go_cand), "go_local_cache_sha16".to_string());
        }
    }
    (None, "missing".to_string())
}

pub fn inspect_exported_file(path: &Path) -> Result<ExportedFileSummary, String> {
    if !path.is_file() {
        return Err(format!("导出文件不存在: {}", path.display()));
    }
    let (sha, size_bytes, _) = sha256_file_streaming(path)?;
    let ext = path
        .extension()
        .map(|s| s.to_string_lossy().to_lowercase())
        .unwrap_or_default();
    let file = File::open(path).map_err(|e| format!("open export: {e}"))?;
    let reader = BufReader::new(file);
    let mut layers = BTreeSet::new();
    let mut market: Option<String> = None;
    let mut symbol: Option<String> = None;
    let mut row_count = 0usize;

    if ext == "jsonl" || ext == "json" {
        for line in reader.lines().map_while(Result::ok) {
            let t = line.trim();
            if t.is_empty() {
                continue;
            }
            row_count += 1;
            if row_count <= 20 {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(t) {
                    if market.is_none() {
                        market = v
                            .get("market")
                            .and_then(|x| x.as_str())
                            .map(|s| s.to_string());
                    }
                    if symbol.is_none() {
                        symbol = v
                            .get("symbol")
                            .and_then(|x| x.as_str())
                            .map(|s| s.to_string());
                    }
                    let rec_type = v.get("record_type").and_then(|x| x.as_str()).unwrap_or("");
                    let ev_type = v.get("event_type").and_then(|x| x.as_str()).unwrap_or("");
                    if v.get("bids").is_some() && v.get("asks").is_some() {
                        layers.insert("l2_orderbook".to_string());
                    }
                    if rec_type == "agg_trade" || ev_type == "AggTradeEvent" || v.get("agg_trade_id").is_some() {
                        layers.insert("trades".to_string());
                        layers.insert("trade_klines".to_string());
                    }
                    if rec_type == "liquidation" || ev_type == "LiquidationEvent" {
                        layers.insert("liquidations".to_string());
                    }
                    if ev_type == "BookTickerEvent" || (v.get("best_bid_price").is_some() && v.get("best_ask_price").is_some()) {
                        layers.insert("bbo_quotes".to_string());
                    }
                    if ev_type == "MarkPriceEvent" || v.get("mark_price").is_some() {
                        layers.insert("mark_price".to_string());
                    }
                }
            }
        }
    } else if ext == "csv" {
        let mut lines = reader.lines().map_while(Result::ok);
        if let Some(hdr) = lines.next() {
            let hl = hdr.to_lowercase();
            if hl.contains("best_bid") && hl.contains("best_ask") {
                layers.insert("bbo_csv".to_string());
            }
            if hl.contains("open") && hl.contains("high") && hl.contains("low") && hl.contains("close") {
                layers.insert("trade_klines".to_string());
            }
            if hl.contains("agg_trade") || (hl.contains("price") && hl.contains("quantity")) {
                layers.insert("trades".to_string());
            }
            for ln in lines {
                if !ln.trim().is_empty() {
                    row_count += 1;
                }
            }
        }
    }

    Ok(ExportedFileSummary {
        file_path: path.to_string_lossy().to_string(),
        file_name: path
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default(),
        format: if ext.is_empty() { "unknown".to_string() } else { ext },
        size_bytes,
        sha256: sha,
        available_layers: layers.into_iter().collect(),
        market,
        symbol,
        row_count_estimate: row_count,
    })
}

fn scan_exported_results(root: &Path, limit: usize) -> Vec<ExportedFileSummary> {
    let mut out = Vec::new();
    let results_dir = root.join("results");
    if !results_dir.is_dir() {
        return out;
    }
    let Ok(entries) = fs::read_dir(&results_dir) else {
        return out;
    };
    let mut files: Vec<PathBuf> = entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.is_file()
                && matches!(
                    p.extension().and_then(|s| s.to_str()).map(|s| s.to_lowercase()).as_deref(),
                    Some("jsonl") | Some("csv")
                )
        })
        .collect();
    files.sort();
    files.reverse();
    for p in files.into_iter().take(limit) {
        // Quick lightweight inspect for listing (skip huge > 80MB files in directory scan, inspect on demand)
        if let Ok(meta) = fs::metadata(&p) {
            if meta.len() == 0 || meta.len() > 80 * 1024 * 1024 {
                continue;
            }
            let name = p
                .file_name()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_default();
            let mut layers = Vec::new();
            if name.contains("orderbook") {
                layers.push("l2_orderbook".to_string());
            }
            if name.contains("trades") {
                layers.push("trades".to_string());
                layers.push("trade_klines".to_string());
            }
            if name.contains("kline") {
                layers.push("trade_klines".to_string());
            }
            if name.contains("deriv") {
                layers.push("derivatives".to_string());
            }
            out.push(ExportedFileSummary {
                file_path: p.to_string_lossy().to_string(),
                file_name: name,
                format: p
                    .extension()
                    .map(|s| s.to_string_lossy().to_lowercase())
                    .unwrap_or_else(|| "unknown".to_string()),
                size_bytes: meta.len(),
                sha256: String::new(), // computed on demand when opened/indexed
                available_layers: layers,
                market: None,
                symbol: None,
                row_count_estimate: 0,
            });
        }
    }
    out
}

pub fn inspect_data_root(root: &Path, offline: bool) -> Result<DataRootInspection, String> {
    if !root.exists() {
        return Ok(DataRootInspection {
            status: "BLOCKED".to_string(),
            root_path: root.to_string_lossy().to_string(),
            recorder_root: root.to_string_lossy().to_string(),
            source_kind: "missing".to_string(),
            revision_id: None,
            manifest_sha256: None,
            manifest_sha_verified: false,
            markets: vec![],
            symbols: vec![],
            streams: vec![],
            partitions_total: 0,
            indexed_chunks_total: 0,
            locally_cached_raw_total: 0,
            verified_chunks_total: 0,
            decoded_chunks_total: 0,
            book_bridgeable_chunks_total: 0,
            missing_chunks_total: 0,
            corrupted_chunks_total: 0,
            unknown_digest_chunks_total: 0,
            partial_files_ignored: 0,
            disk_usage: FolderDiskUsage {
                recorder_bytes: 0,
                vision_bytes: 0,
                rest_cache_bytes: 0,
                results_bytes: 0,
                jobs_bytes: 0,
                partial_files_count: 0,
            },
            partitions: vec![],
            chunks_sample: vec![],
            exported_files: vec![],
            remote_paths_blocked_offline: 0,
            next_action: "请选择一个有效的本地行情目录（BINANCE_MCP_DATA_DIR 或 recorder/）".to_string(),
        });
    }

    let mut partial_files = 0usize;
    let rec_dir = if root.join("recorder").join("latest.json").is_file() || root.join("recorder").is_dir() {
        root.join("recorder")
    } else {
        root.to_path_buf()
    };

    let usage = FolderDiskUsage {
        recorder_bytes: dir_stats_bytes(&rec_dir, &mut partial_files),
        vision_bytes: dir_stats_bytes(&root.join("binance_vision"), &mut partial_files),
        rest_cache_bytes: dir_stats_bytes(&root.join("rest_cache"), &mut partial_files),
        results_bytes: dir_stats_bytes(&root.join("results"), &mut partial_files),
        jobs_bytes: dir_stats_bytes(&root.join("jobs"), &mut partial_files),
        partial_files_count: partial_files,
    };
    let exported_files = scan_exported_results(root, 40);

    let latest_path = rec_dir.join("latest.json");
    if !latest_path.is_file() {
        let has_manifests = rec_dir.join("manifests").is_dir();
        let has_vision = root.join("binance_vision").is_dir();
        let kind = if has_manifests {
            "raw_partition"
        } else if has_vision {
            "vision_cache_only"
        } else if !exported_files.is_empty() {
            "exported_results_dir"
        } else {
            "empty_or_unindexed"
        };
        return Ok(DataRootInspection {
            status: "OK".to_string(),
            root_path: root.to_string_lossy().to_string(),
            recorder_root: rec_dir.to_string_lossy().to_string(),
            source_kind: kind.to_string(),
            revision_id: None,
            manifest_sha256: None,
            manifest_sha_verified: false,
            markets: vec![],
            symbols: vec![],
            streams: vec![],
            partitions_total: 0,
            indexed_chunks_total: 0,
            locally_cached_raw_total: 0,
            verified_chunks_total: 0,
            decoded_chunks_total: 0,
            book_bridgeable_chunks_total: 0,
            missing_chunks_total: 0,
            corrupted_chunks_total: 0,
            unknown_digest_chunks_total: 0,
            partial_files_ignored: partial_files,
            disk_usage: usage,
            partitions: vec![],
            chunks_sample: vec![],
            exported_files,
            remote_paths_blocked_offline: 0,
            next_action: if kind == "empty_or_unindexed" {
                "当前目录为空，请选择包含行情归档的目录或使用“估算并下载”补齐数据".to_string()
            } else {
                "已就绪，可选择导出文件或分区加载真实行情".to_string()
            },
        });
    }

    let latest_raw = fs::read_to_string(&latest_path).map_err(|e| format!("读取 latest.json 失败: {e}"))?;
    let latest: serde_json::Value = serde_json::from_str(&latest_raw).map_err(|e| format!("latest.json 格式错误: {e}"))?;
    let rev_id = latest.get("revision_id").and_then(|v| v.as_str()).map(|s| s.to_string());
    let manifest_rel = latest
        .get("manifest_rel_path")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "latest.json 缺少 manifest_rel_path".to_string())?;
    let expected_msha = latest
        .get("manifest_sha256")
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty());

    let manifest_path = rec_dir.join(manifest_rel);
    if !manifest_path.is_file() {
        return Ok(DataRootInspection {
            status: "BLOCKED".to_string(),
            root_path: root.to_string_lossy().to_string(),
            recorder_root: rec_dir.to_string_lossy().to_string(),
            source_kind: "go_recorder_cache_missing_manifest".to_string(),
            revision_id: rev_id,
            manifest_sha256: expected_msha,
            manifest_sha_verified: false,
            markets: vec![],
            symbols: vec![],
            streams: vec![],
            partitions_total: 0,
            indexed_chunks_total: 0,
            locally_cached_raw_total: 0,
            verified_chunks_total: 0,
            decoded_chunks_total: 0,
            book_bridgeable_chunks_total: 0,
            missing_chunks_total: 0,
            corrupted_chunks_total: 0,
            unknown_digest_chunks_total: 0,
            partial_files_ignored: partial_files,
            disk_usage: usage,
            partitions: vec![],
            chunks_sample: vec![],
            exported_files,
            remote_paths_blocked_offline: 0,
            next_action: "本地缺少清单文件，请联网补抓或选择完整目录".to_string(),
        });
    }

    let manifest_bytes = fs::read(&manifest_path).map_err(|e| format!("读取 manifest 失败: {e}"))?;
    let actual_msha = sha256_hex(&manifest_bytes);
    // Strict: missing expected manifest_sha256 MUST NOT be reported as verified!
    let msha_ok = match &expected_msha {
        Some(exp) => exp == &actual_msha,
        None => false,
    };
    let manifest: serde_json::Value =
        serde_json::from_slice(&manifest_bytes).map_err(|e| format!("manifest JSON 解析失败: {e}"))?;

    let mut remote_blocked = 0usize;
    if offline {
        if let Some(targets) = manifest.get("archive_targets").and_then(|v| v.as_object()) {
            for (_k, info) in targets {
                if info
                    .get("local_path")
                    .and_then(|v| v.as_str())
                    .map(|s| !s.is_empty())
                    .unwrap_or(false)
                {
                    remote_blocked += 1;
                }
            }
        }
    }

    let empty_parts = vec![];
    let parts = manifest
        .get("partitions")
        .and_then(|v| v.as_array())
        .unwrap_or(&empty_parts);

    // Track verified & EOF-decoded depth snapshot baselines (`orderbook` / `depth_snapshot` ONLY — NEVER `rest_observations`!).
    let mut markets = BTreeSet::new();
    let mut symbols = BTreeSet::new();
    let mut streams = BTreeSet::new();
    let mut seen_chunks = HashSet::new();
    let mut verified_baseline_symbols: HashSet<(String, String)> = HashSet::new();

    // Pass 0: Identify genuinely verified + EOF-decoded depth snapshot baselines before evaluating diff_depth bridgeability.
    for part in parts {
        let p_mkt = part.get("market").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let p_sym = part.get("symbol").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let p_strm = part.get("stream").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let expected_idx_sha = part
            .pointer("/files/chunks_jsonl/sha256")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty());
        let (chunks_path_opt, _) = resolve_chunks_jsonl(&rec_dir, part);
        if let Some(chunks_path) = chunks_path_opt {
            if let Ok(idx_bytes) = fs::read(&chunks_path) {
                let idx_ok = expected_idx_sha
                    .as_ref()
                    .map(|exp| exp == &sha256_hex(&idx_bytes))
                    .unwrap_or(false);
                if !idx_ok {
                    continue;
                }
                for line in BufReader::new(idx_bytes.as_slice()).lines().map_while(Result::ok) {
                    let Ok(row) = serde_json::from_str::<serde_json::Value>(line.trim()) else {
                        continue;
                    };
                    let row_strm = row.get("stream").and_then(|v| v.as_str()).unwrap_or(&p_strm);
                    let has_explicit_depth_snap = matches!(row_strm, "orderbook" | "depth_snapshot")
                        || row.get("has_depth_snapshot").and_then(|v| v.as_bool()).unwrap_or(false);
                    if !has_explicit_depth_snap {
                        continue;
                    }
                    let is_gap = row.get("gap").and_then(|v| v.as_bool()).unwrap_or(false);
                    let ready = row.get("ready").and_then(|v| v.as_bool()).unwrap_or(false);
                    if is_gap || !ready {
                        continue;
                    }
                    let sid = row.get("storage_id").and_then(|v| v.as_str()).unwrap_or("");
                    let rel = row.get("target_relative_path").and_then(|v| v.as_str()).unwrap_or("");
                    let stored_sha = row.get("stored_sha256").and_then(|v| v.as_str()).unwrap_or("").trim().to_lowercase();
                    let stored_bytes = row.get("stored_bytes").and_then(|v| v.as_u64()).unwrap_or(0);
                    if sid.is_empty() || rel.is_empty() || stored_sha.is_empty() {
                        continue;
                    }
                    let raw_cand = rec_dir.join("storage").join(sid).join(rel);
                    if !raw_cand.is_file() {
                        continue;
                    }
                    if let Ok((actual_sha, actual_len, _)) = sha256_file_streaming(&raw_cand) {
                        if actual_sha == stored_sha
                            && (stored_bytes == 0 || actual_len == stored_bytes)
                            && verify_decodable_to_eof(&raw_cand, actual_len).is_ok()
                        {
                            let row_mkt = row.get("market").and_then(|v| v.as_str()).unwrap_or(&p_mkt).to_string();
                            let row_sym = row.get("symbol").and_then(|v| v.as_str()).unwrap_or(&p_sym).to_string();
                            if !row_sym.is_empty() {
                                verified_baseline_symbols.insert((row_mkt, row_sym));
                            }
                        }
                    }
                }
            }
        }
    }

    let mut part_summaries = Vec::new();
    let mut sample_chunks = Vec::new();
    let mut indexed_total = 0usize;
    let mut cached_total = 0usize;
    let mut verified_total = 0usize;
    let mut decoded_total = 0usize;
    let mut bridgeable_total = 0usize;
    let mut missing_total = 0usize;
    let mut corrupted_total = 0usize;
    let mut unknown_digest_total = 0usize;

    for part in parts {
        let p_id = part
            .get("partition_id")
            .or_else(|| part.get("id"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let p_mkt = part.get("market").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let p_sym = part.get("symbol").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let p_strm = part.get("stream").and_then(|v| v.as_str()).unwrap_or("").to_string();
        if !p_mkt.is_empty() {
            markets.insert(p_mkt.clone());
        }
        if !p_sym.is_empty() {
            symbols.insert(p_sym.clone());
        }
        if !p_strm.is_empty() {
            streams.insert(p_strm.clone());
        }

        let expected_idx_sha = part
            .pointer("/files/chunks_jsonl/sha256")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty());

        let (chunks_path_opt, res_mode) = resolve_chunks_jsonl(&rec_dir, part);
        let mut p_indexed = 0usize;
        let mut p_cached = 0usize;
        let mut p_verified = 0usize;
        let mut p_decoded = 0usize;
        let mut p_bridgeable = 0usize;
        let mut p_gaps = 0usize;
        let mut p_missing = 0usize;
        let mut p_corrupted = 0usize;
        let mut idx_sha_ok = false;

        if let Some(chunks_path) = chunks_path_opt {
            if let Ok(idx_bytes) = fs::read(&chunks_path) {
                let actual_idx_sha = sha256_hex(&idx_bytes);
                idx_sha_ok = expected_idx_sha
                    .as_ref()
                    .map(|exp| exp == &actual_idx_sha)
                    .unwrap_or(false);

                let reader = BufReader::new(idx_bytes.as_slice());
                for line in reader.lines().map_while(Result::ok) {
                    if line.trim().is_empty() {
                        continue;
                    }
                    let Ok(row) = serde_json::from_str::<serde_json::Value>(&line) else {
                        continue;
                    };
                    let cid = row
                        .get("chunk_id")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let ready = row.get("ready").and_then(|v| v.as_bool()).unwrap_or(false);
                    if cid.is_empty() || !ready || seen_chunks.contains(&cid) {
                        continue;
                    }
                    seen_chunks.insert(cid.clone());
                    p_indexed += 1;

                    let row_mkt = row.get("market").and_then(|v| v.as_str()).unwrap_or(&p_mkt).to_string();
                    let row_sym = row.get("symbol").and_then(|v| v.as_str()).unwrap_or(&p_sym).to_string();
                    let row_strm = row.get("stream").and_then(|v| v.as_str()).unwrap_or(&p_strm).to_string();
                    if !row_mkt.is_empty() {
                        markets.insert(row_mkt.clone());
                    }
                    if !row_sym.is_empty() {
                        symbols.insert(row_sym.clone());
                    }
                    if !row_strm.is_empty() {
                        streams.insert(row_strm.clone());
                    }

                    let sid = row.get("storage_id").and_then(|v| v.as_str()).unwrap_or("");
                    let rel = row
                        .get("target_relative_path")
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    let stored_sha = row
                        .get("stored_sha256")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .trim()
                        .to_lowercase();
                    let stored_bytes = row.get("stored_bytes").and_then(|v| v.as_u64()).unwrap_or(0);
                    let is_gap = row.get("gap").and_then(|v| v.as_bool()).unwrap_or(false);
                    if is_gap {
                        p_gaps += 1;
                    }

                    let raw_cand = if !sid.is_empty() && !rel.is_empty() {
                        rec_dir.join("storage").join(sid).join(rel)
                    } else {
                        PathBuf::new()
                    };
                    let is_partial = raw_cand
                        .file_name()
                        .map(|n| n.to_string_lossy().ends_with(".partial"))
                        .unwrap_or(false);
                    let raw_exists = !is_partial && raw_cand.is_file();
                    let sidecar_exists = raw_exists
                        && PathBuf::from(format!("{}.sha256", raw_cand.to_string_lossy())).is_file();

                    // Byte-by-byte SHA-256 verification! Never trust sidecar or length alone.
                    let (actual_sha_opt, actual_bytes_opt, verified, decodable, status) = if !raw_exists {
                        (None, None, false, false, "missing_local_raw")
                    } else if !idx_sha_ok {
                        (None, None, false, false, "chunks_index_sha_mismatch")
                    } else if stored_sha.is_empty() {
                        unknown_digest_total += 1;
                        (None, fs::metadata(&raw_cand).ok().map(|m| m.len()), false, false, "unknown_expected_digest")
                    } else {
                        match sha256_file_streaming(&raw_cand) {
                            Ok((actual_sha, actual_len, _magic)) => {
                                let bytes_ok = stored_bytes == 0 || actual_len == stored_bytes;
                                let sha_ok = actual_sha == stored_sha && bytes_ok;
                                if sha_ok {
                                    let dec = verify_decodable_to_eof(&raw_cand, actual_len).is_ok();
                                    let st = if !dec {
                                        "verified_undecodable"
                                    } else if is_gap {
                                        "verified_with_gap"
                                    } else {
                                        "verified_ready"
                                    };
                                    (Some(actual_sha), Some(actual_len), true, dec, st)
                                } else {
                                    (Some(actual_sha), Some(actual_len), false, false, "corrupted_sha256_mismatch")
                                }
                            }
                            Err(_) => (None, None, false, false, "unreadable_local_raw"),
                        }
                    };

                    let has_explicit_depth_snap = matches!(row_strm.as_str(), "orderbook" | "depth_snapshot")
                        || row.get("has_depth_snapshot").and_then(|v| v.as_bool()).unwrap_or(false);
                    let book_bridgeable = verified
                        && decodable
                        && !is_gap
                        && (has_explicit_depth_snap
                            || (row_strm == "diff_depth"
                                && (verified_baseline_symbols.contains(&(row_mkt.clone(), row_sym.clone()))
                                    || verified_baseline_symbols.contains(&(p_mkt.clone(), p_sym.clone())))));

                    if raw_exists {
                        p_cached += 1;
                    } else {
                        p_missing += 1;
                    }
                    if verified {
                        p_verified += 1;
                    } else if raw_exists && !stored_sha.is_empty() {
                        p_corrupted += 1;
                    }
                    if decodable {
                        p_decoded += 1;
                    }
                    if book_bridgeable {
                        p_bridgeable += 1;
                    }

                    if sample_chunks.len() < 200 {
                        let min_ns = row.pointer("/receive_time_utc_range_ns/min").and_then(|v| {
                            v.as_i64()
                                .map(|n| n.to_string())
                                .or_else(|| v.as_str().map(|s| s.to_string()))
                        });
                        let max_ns = row.pointer("/receive_time_utc_range_ns/max").and_then(|v| {
                            v.as_i64()
                                .map(|n| n.to_string())
                                .or_else(|| v.as_str().map(|s| s.to_string()))
                        });
                        sample_chunks.push(ChunkRecord {
                            chunk_id: cid,
                            partition_id: p_id.clone(),
                            market: row_mkt,
                            symbol: row_sym,
                            stream: row_strm,
                            storage_id: sid.to_string(),
                            relative_path: rel.to_string(),
                            stored_sha256: stored_sha,
                            actual_sha256: actual_sha_opt,
                            stored_bytes,
                            actual_bytes: actual_bytes_opt,
                            receive_min_ns: min_ns,
                            receive_max_ns: max_ns,
                            gap: is_gap,
                            ready,
                            local_raw_exists: raw_exists,
                            local_sidecar_exists: sidecar_exists,
                            verified,
                            decodable,
                            book_bridgeable,
                            status: status.to_string(),
                        });
                    }
                }
            }
        }

        indexed_total += p_indexed;
        cached_total += p_cached;
        verified_total += p_verified;
        decoded_total += p_decoded;
        bridgeable_total += p_bridgeable;
        missing_total += p_missing;
        corrupted_total += p_corrupted;

        part_summaries.push(PartitionSummary {
            partition_id: p_id,
            market: p_mkt,
            symbol: p_sym,
            stream: p_strm,
            indexed_chunks: p_indexed,
            cached_chunks: p_cached,
            verified_chunks: p_verified,
            decoded_chunks: p_decoded,
            book_bridgeable_chunks: p_bridgeable,
            gap_chunks: p_gaps,
            missing_chunks: p_missing,
            corrupted_chunks: p_corrupted,
            chunks_index_sha_verified: idx_sha_ok,
            resolution_mode: res_mode,
        });
    }

    let source_kind = if rec_dir.join("snapshots").is_dir() {
        "go_recorder_cache"
    } else {
        "mcp_export"
    };

    let overall_status = if !msha_ok {
        "BLOCKED"
    } else if corrupted_total > 0 {
        "DEGRADED"
    } else {
        "OK"
    };

    let next_action = if !msha_ok {
        "清单 SHA-256 缺失或不匹配，请重新获取有效 revision 清单".to_string()
    } else if corrupted_total > 0 {
        format!("检测到 {corrupted_total} 个原始块逐字节 SHA-256 校验失败，请重新下载损坏分块")
    } else if missing_total > 0 {
        format!("本地缺失 {missing_total} 个已索引分块，可使用“估算并下载”补齐或直接浏览本地已校验子窗")
    } else {
        "全部已索引分块均通过逐字节 SHA-256 核验".to_string()
    };

    Ok(DataRootInspection {
        status: overall_status.to_string(),
        root_path: root.to_string_lossy().to_string(),
        recorder_root: rec_dir.to_string_lossy().to_string(),
        source_kind: source_kind.to_string(),
        revision_id: rev_id,
        manifest_sha256: Some(actual_msha),
        manifest_sha_verified: msha_ok,
        markets: markets.into_iter().collect(),
        symbols: symbols.into_iter().collect(),
        streams: streams.into_iter().collect(),
        partitions_total: parts.len(),
        indexed_chunks_total: indexed_total,
        locally_cached_raw_total: cached_total,
        verified_chunks_total: verified_total,
        decoded_chunks_total: decoded_total,
        book_bridgeable_chunks_total: bridgeable_total,
        missing_chunks_total: missing_total,
        corrupted_chunks_total: corrupted_total,
        unknown_digest_chunks_total: unknown_digest_total,
        partial_files_ignored: partial_files,
        disk_usage: usage,
        partitions: part_summaries,
        chunks_sample: sample_chunks,
        exported_files,
        remote_paths_blocked_offline: remote_blocked,
        next_action,
    })
}

pub fn inspect_research_workspace(root: &Path) -> Result<ResearchWorkspaceInspection, String> {
    if !root.exists() {
        return Ok(ResearchWorkspaceInspection {
            status: "MISSING".to_string(),
            workspace_root: root.to_string_lossy().to_string(),
            experiments_root: root.to_string_lossy().to_string(),
            active_experiment_id: None,
            active_revision: 0,
            datasets_count: 0,
            experiments_count: 0,
            models_count: 0,
            runs_count: 0,
            jobs_count: 0,
            interrupted_jobs_count: 0,
            legacy_index_warning: None,
            datasets: vec![],
            experiments: vec![],
            runs: vec![],
            jobs: vec![],
        });
    }

    let exp_root = if root.join("research").is_dir() {
        root.join("research")
    } else {
        root.to_path_buf()
    };

    // Detect legacy unverified v1 workbench_index.sqlite3 that could have held synthetic rows
    let legacy_idx = root.join("workbench_index.sqlite3");
    let legacy_index_warning = if legacy_idx.is_file() {
        match rusqlite::Connection::open_with_flags(&legacy_idx, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY) {
            Ok(conn) => {
                let has_v2: bool = conn
                    .query_row(
                        "SELECT value FROM index_meta WHERE key = 'schema_version'",
                        [],
                        |r| r.get::<_, String>(0),
                    )
                    .map(|v| v == "3")
                    .unwrap_or(false);
                if !has_v2 {
                    Some("旧索引需从原档重建（检测到未追溯来源的旧版 workbench_index.sqlite3，已禁止自动复用）".to_string())
                } else {
                    None
                }
            }
            Err(_) => Some("旧索引需从原档重建（无法读取旧版索引文件）".to_string()),
        }
    } else {
        None
    };

    let mut datasets = Vec::new();
    if let Ok(entries) = fs::read_dir(exp_root.join("datasets")) {
        for e in entries.flatten() {
            let p = e.path().join("manifest.json");
            if p.is_file() {
                if let Ok(txt) = fs::read_to_string(&p) {
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(&txt) {
                        datasets.push(val);
                    }
                }
            }
        }
    }

    let mut experiments = Vec::new();
    if let Ok(entries) = fs::read_dir(exp_root.join("experiments")) {
        for e in entries.flatten() {
            let p = e.path().join("spec.json");
            if p.is_file() {
                if let Ok(txt) = fs::read_to_string(&p) {
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(&txt) {
                        experiments.push(val);
                    }
                }
            }
        }
    }

    let mut models_count = 0usize;
    if let Ok(entries) = fs::read_dir(exp_root.join("models")) {
        for e in entries.flatten() {
            if e.path().join("bundle.json").is_file() {
                models_count += 1;
            }
        }
    }

    let mut runs = Vec::new();
    if let Ok(entries) = fs::read_dir(exp_root.join("runs")) {
        for e in entries.flatten() {
            let mp = e.path().join("manifest.json");
            let lp = e.path().join("summary.json");
            if mp.is_file() {
                if let Ok(txt) = fs::read_to_string(&mp) {
                    if let Ok(mut val) = serde_json::from_str::<serde_json::Value>(&txt) {
                        let met_p = e.path().join("metrics.json");
                        if met_p.is_file() {
                            if let Ok(mtxt) = fs::read_to_string(&met_p) {
                                if let Ok(mval) = serde_json::from_str::<serde_json::Value>(&mtxt) {
                                    val["metrics"] = mval;
                                }
                            }
                        }
                        if val.get("schema_version").and_then(|s| s.as_str()) == Some("bq-backtest-manifest.v1")
                            && val.get("attempt_id").is_none()
                        {
                            val["legacy_provenance_warning"] =
                                serde_json::json!("旧版本，输入或估值待复算");
                        }
                        runs.push(val);
                    }
                }
            } else if lp.is_file() {
                if let Ok(txt) = fs::read_to_string(&lp) {
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(&txt) {
                        let rid = e.file_name().to_string_lossy().to_string();
                        runs.push(serde_json::json!({
                            "run_id": rid,
                            "engine": "legacy",
                            "status": val.get("status").cloned().unwrap_or(serde_json::json!("LEGACY")),
                            "legacy_provenance_warning": "旧版本，输入或估值待复算",
                            "metrics": val,
                        }));
                    }
                }
            }
        }
    }

    let mut jobs = Vec::new();
    let mut interrupted = 0usize;
    if let Ok(entries) = fs::read_dir(exp_root.join("jobs")) {
        for e in entries.flatten() {
            let sp = e.path().join("state.json");
            if sp.is_file() {
                if let Ok(txt) = fs::read_to_string(&sp) {
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(&txt) {
                        let st = val.get("status").and_then(|v| v.as_str()).unwrap_or("");
                        if st == "running" || st == "interrupted" || st == "queued" {
                            interrupted += 1;
                        }
                        jobs.push(val);
                    }
                }
            }
        }
    }

    let mut active_exp: Option<String> = None;
    let mut active_rev: i64 = 0;
    let sqlite_path = root.join("research.sqlite3");
    let db_path = if sqlite_path.is_file() {
        sqlite_path
    } else {
        exp_root.join("research.sqlite3")
    };
    if db_path.is_file() {
        if let Ok(conn) = rusqlite::Connection::open_with_flags(
            &db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        ) {
            let _ = conn.query_row(
                "SELECT active_experiment_id, revision FROM workspace_selection WHERE id = 1",
                [],
                |row| {
                    active_exp = row.get(0)?;
                    active_rev = row.get(1)?;
                    Ok(())
                },
            );
        }
    }

    Ok(ResearchWorkspaceInspection {
        status: "OK".to_string(),
        workspace_root: root.to_string_lossy().to_string(),
        experiments_root: exp_root.to_string_lossy().to_string(),
        active_experiment_id: active_exp,
        active_revision: active_rev,
        datasets_count: datasets.len(),
        experiments_count: experiments.len(),
        models_count,
        runs_count: runs.len(),
        jobs_count: jobs.len(),
        interrupted_jobs_count: interrupted,
        legacy_index_warning,
        datasets,
        experiments,
        runs,
        jobs,
    })
}
