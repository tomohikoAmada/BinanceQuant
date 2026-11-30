//! Cross-platform read-only adapter for Recorder MCP data directories (R9 / SHA16 layout)
//! and M-NT4.5 BinanceResearchMCP workspaces.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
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
    pub stored_bytes: u64,
    pub receive_min_ns: Option<String>,
    pub receive_max_ns: Option<String>,
    pub gap: bool,
    pub ready: bool,
    pub local_raw_exists: bool,
    pub local_sidecar_exists: bool,
    pub verified: bool,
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
    pub gap_chunks: usize,
    pub missing_chunks: usize,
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
    pub indexed_chunks_total: usize,
    pub locally_cached_raw_total: usize,
    pub verified_chunks_total: usize,
    pub missing_chunks_total: usize,
    pub corrupted_chunks_total: usize,
    pub partial_files_ignored: usize,
    pub disk_usage: FolderDiskUsage,
    pub partitions: Vec<PartitionSummary>,
    pub chunks_sample: Vec<ChunkRecord>,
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

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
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
    let part_id = part.get("partition_id").and_then(|v| v.as_str()).unwrap_or("");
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
            missing_chunks_total: 0,
            corrupted_chunks_total: 0,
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
            remote_paths_blocked_offline: 0,
            next_action: "Select an existing BINANCE_MCP_DATA_DIR or recorder directory".to_string(),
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

    let latest_path = rec_dir.join("latest.json");
    if !latest_path.is_file() {
        // Check Vision / standalone cold partition
        let has_manifests = rec_dir.join("manifests").is_dir();
        let has_vision = root.join("binance_vision").is_dir();
        let kind = if has_manifests {
            "raw_partition"
        } else if has_vision {
            "vision_cache_only"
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
            missing_chunks_total: 0,
            corrupted_chunks_total: 0,
            partial_files_ignored: partial_files,
            disk_usage: usage,
            partitions: vec![],
            chunks_sample: vec![],
            remote_paths_blocked_offline: 0,
            next_action: if kind == "empty_or_unindexed" {
                "Run manage_local_cache prefetch or choose another Recorder directory".to_string()
            } else {
                "Ready for inspection".to_string()
            },
        });
    }

    let latest_raw = fs::read_to_string(&latest_path).map_err(|e| format!("Failed reading latest.json: {e}"))?;
    let latest: serde_json::Value = serde_json::from_str(&latest_raw).map_err(|e| format!("Invalid latest.json: {e}"))?;
    let rev_id = latest.get("revision_id").and_then(|v| v.as_str()).map(|s| s.to_string());
    let manifest_rel = latest
        .get("manifest_rel_path")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "latest.json missing manifest_rel_path".to_string())?;
    let expected_msha = latest.get("manifest_sha256").and_then(|v| v.as_str()).map(|s| s.to_string());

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
            missing_chunks_total: 0,
            corrupted_chunks_total: 0,
            partial_files_ignored: partial_files,
            disk_usage: usage,
            partitions: vec![],
            chunks_sample: vec![],
            remote_paths_blocked_offline: 0,
            next_action: "Manifest missing locally; reconnect network & prefetch or select complete directory".to_string(),
        });
    }

    let manifest_bytes = fs::read(&manifest_path).map_err(|e| format!("Read manifest error: {e}"))?;
    let actual_msha = sha256_hex(&manifest_bytes);
    let msha_ok = expected_msha.as_ref().map(|e| e == &actual_msha).unwrap_or(true);
    let manifest: serde_json::Value = serde_json::from_slice(&manifest_bytes).map_err(|e| format!("Invalid manifest JSON: {e}"))?;

    // Check archive_targets remote local_path isolation when offline=true
    let mut remote_blocked = 0usize;
    if offline {
        if let Some(targets) = manifest.get("archive_targets").and_then(|v| v.as_object()) {
            for (_k, info) in targets {
                if info.get("local_path").and_then(|v| v.as_str()).map(|s| !s.is_empty()).unwrap_or(false) {
                    remote_blocked += 1;
                }
            }
        }
    }

    let empty_parts = vec![];
    let parts = manifest.get("partitions").and_then(|v| v.as_array()).unwrap_or(&empty_parts);

    let mut markets = BTreeSet::new();
    let mut symbols = BTreeSet::new();
    let mut streams = BTreeSet::new();
    let mut seen_chunks = HashSet::new();

    let mut part_summaries = Vec::new();
    let mut sample_chunks = Vec::new();
    let mut indexed_total = 0usize;
    let mut cached_total = 0usize;
    let mut verified_total = 0usize;
    let mut missing_total = 0usize;
    let mut corrupted_total = 0usize;

    for part in parts {
        let p_id = part.get("partition_id").and_then(|v| v.as_str()).unwrap_or("").to_string();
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

        let (chunks_path_opt, res_mode) = resolve_chunks_jsonl(&rec_dir, part);
        let mut p_indexed = 0usize;
        let mut p_cached = 0usize;
        let mut p_verified = 0usize;
        let mut p_gaps = 0usize;
        let mut p_missing = 0usize;

        if let Some(chunks_path) = chunks_path_opt {
            if let Ok(file) = File::open(&chunks_path) {
                let reader = BufReader::new(file);
                for line in reader.lines().map_while(Result::ok) {
                    if line.trim().is_empty() {
                        continue;
                    }
                    let Ok(row) = serde_json::from_str::<serde_json::Value>(&line) else {
                        continue;
                    };
                    let cid = row.get("chunk_id").and_then(|v| v.as_str()).unwrap_or("").to_string();
                    let ready = row.get("ready").and_then(|v| v.as_bool()).unwrap_or(false);
                    if cid.is_empty() || !ready || seen_chunks.contains(&cid) {
                        continue;
                    }
                    seen_chunks.insert(cid.clone());
                    p_indexed += 1;

                    let sid = row.get("storage_id").and_then(|v| v.as_str()).unwrap_or("");
                    let rel = row.get("target_relative_path").and_then(|v| v.as_str()).unwrap_or("");
                    let stored_sha = row.get("stored_sha256").and_then(|v| v.as_str()).unwrap_or("").to_string();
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

                    let verified = if raw_exists && !stored_sha.is_empty() {
                        if sidecar_exists {
                            true
                        } else if let Ok(meta) = fs::metadata(&raw_cand) {
                            meta.len() == stored_bytes || stored_bytes == 0
                        } else {
                            false
                        }
                    } else {
                        false
                    };

                    if raw_exists {
                        p_cached += 1;
                    } else {
                        p_missing += 1;
                    }
                    if verified {
                        p_verified += 1;
                    } else if raw_exists {
                        corrupted_total += 1;
                    }

                    let status = if !raw_exists {
                        "missing_local_raw"
                    } else if !verified {
                        "corrupted_or_unsealed"
                    } else if is_gap {
                        "verified_with_gap"
                    } else {
                        "verified_ready"
                    };

                    if sample_chunks.len() < 200 {
                        let min_ns = row.pointer("/receive_time_utc_range_ns/min").and_then(|v| {
                            v.as_i64().map(|n| n.to_string()).or_else(|| v.as_str().map(|s| s.to_string()))
                        });
                        let max_ns = row.pointer("/receive_time_utc_range_ns/max").and_then(|v| {
                            v.as_i64().map(|n| n.to_string()).or_else(|| v.as_str().map(|s| s.to_string()))
                        });
                        sample_chunks.push(ChunkRecord {
                            chunk_id: cid,
                            partition_id: p_id.clone(),
                            market: row.get("market").and_then(|v| v.as_str()).unwrap_or(&p_mkt).to_string(),
                            symbol: row.get("symbol").and_then(|v| v.as_str()).unwrap_or(&p_sym).to_string(),
                            stream: row.get("stream").and_then(|v| v.as_str()).unwrap_or(&p_strm).to_string(),
                            storage_id: sid.to_string(),
                            relative_path: rel.to_string(),
                            stored_sha256: stored_sha,
                            stored_bytes,
                            receive_min_ns: min_ns,
                            receive_max_ns: max_ns,
                            gap: is_gap,
                            ready,
                            local_raw_exists: raw_exists,
                            local_sidecar_exists: sidecar_exists,
                            verified,
                            status: status.to_string(),
                        });
                    }
                }
            }
        }

        indexed_total += p_indexed;
        cached_total += p_cached;
        verified_total += p_verified;
        missing_total += p_missing;

        part_summaries.push(PartitionSummary {
            partition_id: p_id,
            market: p_mkt,
            symbol: p_sym,
            stream: p_strm,
            indexed_chunks: p_indexed,
            cached_chunks: p_cached,
            verified_chunks: p_verified,
            gap_chunks: p_gaps,
            missing_chunks: p_missing,
            resolution_mode: res_mode,
        });
    }

    let source_kind = if rec_dir.join("snapshots").is_dir() {
        "go_recorder_cache"
    } else {
        "mcp_export"
    };

    Ok(DataRootInspection {
        status: if msha_ok { "OK" } else { "BLOCKED" }.to_string(),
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
        missing_chunks_total: missing_total,
        corrupted_chunks_total: corrupted_total,
        partial_files_ignored: partial_files,
        disk_usage: usage,
        partitions: part_summaries,
        chunks_sample: sample_chunks,
        remote_paths_blocked_offline: remote_blocked,
        next_action: if missing_total > 0 {
            format!("{missing_total} indexed chunks missing locally; use manage_local_cache estimate/prefetch or browse cached partitions")
        } else {
            "All indexed partitions locally cached & verified".to_string()
        },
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
        datasets,
        experiments,
        runs,
        jobs,
    })
}
