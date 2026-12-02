//! Independent, strictly isolated performance benchmark suite (`workbench-bench`).
//!
//! Guarantees (M-NT4.6 Work Package D):
//! - All benchmark artifacts and temporary SQLite databases are written EXCLUSIVELY under
//!   `<os_cache_dir>/BinanceResearchWorkbench/benchmarks/<run-id>/`.
//! - NEVER accepts a writable business workspace or data root path; optional `--input` paths
//!   are strictly opened read-only and verified unchanged via SHA-256 before & after execution.
//! - Synthetic datasets are explicitly tagged `SYNTHETIC_BENCHMARK` with deterministic seed
//!   and documented distribution, and are completely isolated from production `sqlite_index.rs`.
//! - Semantic truth verification runs BEFORE any performance check can pass (`within_budget`).
//! - Uses fixed nearest-rank percentile calculation: `idx = ceil(p * n) - 1`, outputting raw
//!   sample arrays alongside `n`, `cold`, `p50`, `p95`, `max`, OS/arch/CPU/build mode/commit.

use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crate::sqlite_index::{
    default_app_cache_dir, import_real_files_atomic, init_index_db, query_chart_window,
    query_l2_frames, query_trade_klines, rebuild_quote_rollups, ClockMode,
};

static RUN_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SuiteCatalogEntry {
    pub id: String,
    pub runner: String, // "workbench-bench" | "external_script"
    pub data_origin: String,
    pub description: String,
    pub command_hint: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SemanticCheckItem {
    pub name: String,
    pub passed: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatencyStats {
    pub n: usize,
    pub percentile_method: String,
    pub cold_first_ms: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub max_ms: f64,
    pub raw_samples_ms: Vec<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchEnvironment {
    pub os: String,
    pub arch: String,
    pub cpu_threads: usize,
    pub build_profile: String,
    pub git_commit: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchmarkReport {
    pub run_id: String,
    pub suite: String,
    pub data_origin: String,
    pub generator_seed: Option<u64>,
    pub generator_distribution: Option<String>,
    pub isolation_dir: String,
    pub readonly_input: Option<String>,
    pub total_rows: usize,
    pub cold_build_ms: f64,
    pub throughput_mb_per_s: Option<f64>,
    pub query_stats: LatencyStats,
    pub semantic_verified: bool,
    pub semantic_checks: Vec<SemanticCheckItem>,
    pub within_budget: bool,
    pub budget_note: String,
    pub environment: BenchEnvironment,
}

pub fn benchmarks_root_dir() -> PathBuf {
    default_app_cache_dir().join("benchmarks")
}

pub fn list_suites() -> Vec<SuiteCatalogEntry> {
    vec![
        SuiteCatalogEntry {
            id: "sqlite_index_1m_synthetic".to_string(),
            runner: "workbench-bench".to_string(),
            data_origin: "SYNTHETIC_BENCHMARK".to_string(),
            description: "100 万行合成报价冷建索引 + 100ms 聚合边界真值校验 + 25 次缩放窗口延迟（独立隔离目录）".to_string(),
            command_hint: "workbench-bench run sqlite_index_1m_synthetic --rows 1000000 --seed 20261201".to_string(),
        },
        SuiteCatalogEntry {
            id: "sqlite_index_real_jsonl".to_string(),
            runner: "workbench-bench".to_string(),
            data_origin: "REAL_FILE_READONLY".to_string(),
            description: "只读读取真实 Recorder 导出 JSONL（L2 或成交），校验前后 SHA-256 不变、建索引并测试查询延迟".to_string(),
            command_hint: "workbench-bench run sqlite_index_real_jsonl --input ~/binance-mcp-data/results/trades_liq_recorder_*.jsonl".to_string(),
        },
        SuiteCatalogEntry {
            id: "query_window_boundary_parity".to_string(),
            runner: "workbench-bench".to_string(),
            data_origin: "SYNTHETIC_BENCHMARK".to_string(),
            description: "校验半开区间 [lo, hi) 与 100ms 聚合边界回退在 20 个随机非整百毫秒窗口上与原始扫描零偏差".to_string(),
            command_hint: "workbench-bench run query_window_boundary_parity".to_string(),
        },
        SuiteCatalogEntry {
            id: "chunk_sha256_throughput".to_string(),
            runner: "workbench-bench".to_string(),
            data_origin: "SYNTHETIC_BENCHMARK".to_string(),
            description: "测试流式 SHA-256 校验吞吐（MB/s）与等长篡改拦截真值".to_string(),
            command_hint: "workbench-bench run chunk_sha256_throughput".to_string(),
        },
        SuiteCatalogEntry {
            id: "mnt2_l2_bench".to_string(),
            runner: "external_script".to_string(),
            data_origin: "REPO_BENCHMARK".to_string(),
            description: "Nautilus L2 盘口桥接吞吐基准（BinanceQuant/scripts/mnt2_l2_bench.py）".to_string(),
            command_hint: ".venv-nautilus-bmd1/bin/python scripts/mnt2_l2_bench.py".to_string(),
        },
        SuiteCatalogEntry {
            id: "mnt2_5_route_a_bench".to_string(),
            runner: "external_script".to_string(),
            data_origin: "REPO_BENCHMARK".to_string(),
            description: "M-NT2.5 Route A 特征/策略路径基准（scripts/mnt2_5_route_a_bench.py）".to_string(),
            command_hint: ".venv-nautilus-bmd1/bin/python scripts/mnt2_5_route_a_bench.py".to_string(),
        },
        SuiteCatalogEntry {
            id: "mnt2_5_route_b_bench".to_string(),
            runner: "external_script".to_string(),
            data_origin: "REPO_BENCHMARK".to_string(),
            description: "M-NT2.5 Route B 路径基准（scripts/mnt2_5_route_b_bench.py）".to_string(),
            command_hint: ".venv-nautilus-bmd1/bin/python scripts/mnt2_5_route_b_bench.py".to_string(),
        },
        SuiteCatalogEntry {
            id: "recorder_c4p_bench".to_string(),
            runner: "external_script".to_string(),
            data_origin: "REPO_BENCHMARK".to_string(),
            description: "Recorder C4P 录制与落盘性能基准（BinanceMarketDataRecorder/deployment/benchmark_c4p.py）".to_string(),
            command_hint: "python3 ../BinanceMarketDataRecorder/deployment/benchmark_c4p.py".to_string(),
        },
        SuiteCatalogEntry {
            id: "projection_full_bench".to_string(),
            runner: "external_script".to_string(),
            data_origin: "REPO_BENCHMARK".to_string(),
            description: "Projection 网关全链路基准（Projection/scripts/benchmark-full.sh）".to_string(),
            command_hint: "bash ../Projection/scripts/benchmark-full.sh".to_string(),
        },
    ]
}

/// Nearest-rank percentile: `idx = ceil(p * n) - 1`, clamped to `[0, n - 1]`.
pub fn nearest_rank_percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let n = sorted.len();
    let rank = ((p * (n as f64)).ceil() as isize - 1).clamp(0, (n - 1) as isize) as usize;
    sorted[rank]
}

fn summarize_samples(samples: Vec<f64>) -> LatencyStats {
    let cold_first_ms = samples.first().copied().unwrap_or(0.0);
    let mut sorted = samples.clone();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let p50_ms = nearest_rank_percentile(&sorted, 0.50);
    let p95_ms = nearest_rank_percentile(&sorted, 0.95);
    let max_ms = sorted.last().copied().unwrap_or(0.0);
    LatencyStats {
        n: samples.len(),
        percentile_method: "nearest_rank_ceil_p_n_minus_1".to_string(),
        cold_first_ms,
        p50_ms,
        p95_ms,
        max_ms,
        raw_samples_ms: samples,
    }
}

fn detect_git_commit() -> Option<String> {
    let out = std::process::Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .output()
        .ok()?;
    if out.status.success() {
        let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if !s.is_empty() {
            return Some(s);
        }
    }
    None
}

fn collect_env() -> BenchEnvironment {
    BenchEnvironment {
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        cpu_threads: std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1),
        build_profile: if cfg!(debug_assertions) {
            "debug".to_string()
        } else {
            "release".to_string()
        },
        git_commit: detect_git_commit(),
    }
}

fn allocate_isolated_run_dir(suite: &str) -> Result<(String, PathBuf), String> {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let seq = RUN_SEQ.fetch_add(1, Ordering::Relaxed);
    let safe_suite: String = suite
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' })
        .collect();
    let run_id = format!("{safe_suite}_{ms}_{}_{seq}", std::process::id());
    let dir = benchmarks_root_dir().join(&run_id);
    fs::create_dir_all(&dir).map_err(|e| format!("create isolated bench dir: {e}"))?;
    Ok((run_id, dir))
}

fn sha256_file(path: &Path) -> Result<String, String> {
    let f = File::open(path).map_err(|e| format!("open for sha256: {e}"))?;
    let mut reader = BufReader::with_capacity(256 * 1024, f);
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = reader.read(&mut buf).map_err(|e| format!("read for sha256: {e}"))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Deterministic SplitMix64 PRNG for explicitly tagged SYNTHETIC_BENCHMARK runs only.
struct SplitMix64(u64);
impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn next_unit_f64(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64) * (1.0 / ((1u64 << 53) as f64))
    }
}

/// Populates an isolated SQLite v2 DB with synthetic benchmark quotes (STRICTLY inside `bench_suite.rs`,
/// tagged `source = "SYNTHETIC_BENCHMARK"`), streaming 100ms rollups in the same single pass.
fn populate_isolated_synthetic_quotes(
    db_path: &Path,
    rows: usize,
    seed: u64,
    base_ns: i64,
    step_ns: i64,
) -> Result<f64, String> {
    const BUCKET_NS: i64 = 100_000_000;
    let t0 = Instant::now();
    let mut conn = init_index_db(db_path)?;
    conn.execute_batch(
        "PRAGMA journal_mode = MEMORY; PRAGMA locking_mode = EXCLUSIVE; PRAGMA synchronous = OFF; PRAGMA cache_size = -65536; PRAGMA temp_store = MEMORY;
         DROP INDEX IF EXISTS uq_quote_idempotent;
         DROP INDEX IF EXISTS idx_quote_mkt_sym_ts;
         DROP INDEX IF EXISTS idx_quote_mkt_sym_exch;
         DROP INDEX IF EXISTS idx_qrollup_mkt_sym_clk_bkt;",
    )
    .map_err(|e| format!("prep bench db: {e}"))?;

    let mut rng = SplitMix64(seed);
    let gap_lo = rows / 2;
    let gap_hi = gap_lo + (rows / 50).max(5);

    struct StreamAcc {
        bucket_ns: i64,
        first_ts: i64,
        last_ts: i64,
        first_mid: f64,
        last_mid: f64,
        low_mid: f64,
        high_mid: f64,
        sum_bid: f64,
        sum_ask: f64,
        sum_mid: f64,
        min_health: i64,
        row_count: i64,
    }
    impl StreamAcc {
        fn new(bkt: i64, ts: i64, bid: f64, ask: f64, mid: f64, health: i64) -> Self {
            Self {
                bucket_ns: bkt,
                first_ts: ts,
                last_ts: ts,
                first_mid: mid,
                last_mid: mid,
                low_mid: mid,
                high_mid: mid,
                sum_bid: bid,
                sum_ask: ask,
                sum_mid: mid,
                min_health: health,
                row_count: 1,
            }
        }
        fn push(&mut self, ts: i64, bid: f64, ask: f64, mid: f64, health: i64) {
            self.last_ts = ts;
            self.last_mid = mid;
            if mid < self.low_mid {
                self.low_mid = mid;
            }
            if mid > self.high_mid {
                self.high_mid = mid;
            }
            self.sum_bid += bid;
            self.sum_ask += ask;
            self.sum_mid += mid;
            if health < self.min_health {
                self.min_health = health;
            }
            self.row_count += 1;
        }
    }

    let mut sv_rollups: Vec<StreamAcc> = Vec::with_capacity((rows / 100).max(16));
    let mut sv_cur: Option<StreamAcc> = None;

    let tx = conn.transaction().map_err(|e| format!("begin bench tx: {e}"))?;
    {
        let mut stmt = tx
            .prepare_cached(
                "INSERT INTO quote_events
                 (market, symbol, ts_ns, exch_ts_ns, bid, ask, mid, health, source, source_file)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'SYNTHETIC_BENCHMARK', 'isolated_bench')",
            )
            .map_err(|e| format!("prep bench insert: {e}"))?;

        let mut price = 65_000.0f64;
        for i in 0..rows {
            let ts = base_ns + (i as i64) * step_ns;
            let exch_ts = ts - 4_000_000;
            let step = (rng.next_unit_f64() - 0.5) * 0.4;
            price = (price + step).max(1000.0);
            let spread = 0.1 + ((i % 5) as f64) * 0.05;
            let bid = price;
            let ask = price + spread;
            let mid = 0.5 * (bid + ask);
            let health = if i >= gap_lo && i < gap_hi { 0i64 } else { 1i64 };
            stmt.execute(params!["SPOT", "BTCUSDT", ts, exch_ts, bid, ask, mid, health])
                .map_err(|e| format!("insert bench row: {e}"))?;

            let bkt = ts.div_euclid(BUCKET_NS) * BUCKET_NS;
            match sv_cur.as_mut() {
                Some(acc) if acc.bucket_ns == bkt => acc.push(ts, bid, ask, mid, health),
                _ => {
                    if let Some(prev) = sv_cur.take() {
                        sv_rollups.push(prev);
                    }
                    sv_cur = Some(StreamAcc::new(bkt, ts, bid, ask, mid, health));
                }
            }
        }
        if let Some(prev) = sv_cur.take() {
            sv_rollups.push(prev);
        }

        let mut rstmt = tx
            .prepare_cached(
                "INSERT INTO quote_rollup_100ms
                 (market, symbol, clock_mode, bucket_ns, first_ts, last_ts, first_mid, last_mid,
                  low_mid, high_mid, sum_bid, sum_ask, sum_mid, min_health, row_count, sample_source)
                 VALUES ('SPOT', 'BTCUSDT', 'strategy_visible', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 'SYNTHETIC_BENCHMARK')",
            )
            .map_err(|e| format!("prep bench rollup insert: {e}"))?;
        for r in sv_rollups {
            rstmt
                .execute(params![
                    r.bucket_ns,
                    r.first_ts,
                    r.last_ts,
                    r.first_mid,
                    r.last_mid,
                    r.low_mid,
                    r.high_mid,
                    r.sum_bid,
                    r.sum_ask,
                    r.sum_mid,
                    r.min_health,
                    r.row_count
                ])
                .map_err(|e| format!("insert bench rollup: {e}"))?;
        }
    }
    tx.commit().map_err(|e| format!("commit bench tx: {e}"))?;

    conn.execute_batch(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_quote_idempotent ON quote_events (market, symbol, ts_ns, bid, ask);
         CREATE INDEX IF NOT EXISTS idx_qrollup_mkt_sym_clk_bkt ON quote_rollup_100ms (market, symbol, clock_mode, bucket_ns);
         PRAGMA locking_mode = NORMAL; PRAGMA journal_mode = WAL;",
    )
    .map_err(|e| format!("rebuild bench idx: {e}"))?;

    Ok(t0.elapsed().as_secs_f64() * 1000.0)
}

fn direct_raw_bounds_check(
    db_path: &Path,
    market: &str,
    symbol: &str,
    lo: i64,
    hi: i64,
) -> Result<(usize, f64, f64, f64, f64), String> {
    let conn = Connection::open(db_path).map_err(|e| format!("open for parity: {e}"))?;
    let (cnt, min_mid, max_mid): (i64, f64, f64) = conn
        .query_row(
            "SELECT COUNT(*), MIN(mid), MAX(mid) FROM quote_events
             WHERE market = ?1 AND symbol = ?2 AND ts_ns >= ?3 AND ts_ns < ?4",
            params![market, symbol, lo, hi],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(|e| format!("raw agg check: {e}"))?;
    let first_mid: f64 = conn
        .query_row(
            "SELECT mid FROM quote_events
             WHERE market = ?1 AND symbol = ?2 AND ts_ns >= ?3 AND ts_ns < ?4
             ORDER BY ts_ns ASC, rowid ASC LIMIT 1",
            params![market, symbol, lo, hi],
            |r| r.get(0),
        )
        .map_err(|e| format!("raw first check: {e}"))?;
    let last_mid: f64 = conn
        .query_row(
            "SELECT mid FROM quote_events
             WHERE market = ?1 AND symbol = ?2 AND ts_ns >= ?3 AND ts_ns < ?4
             ORDER BY ts_ns DESC, rowid DESC LIMIT 1",
            params![market, symbol, lo, hi],
            |r| r.get(0),
        )
        .map_err(|e| format!("raw last check: {e}"))?;
    Ok((cnt as usize, first_mid, max_mid, min_mid, last_mid))
}

fn run_sqlite_1m_synthetic(rows: usize, seed: u64) -> Result<BenchmarkReport, String> {
    let (run_id, run_dir) = allocate_isolated_run_dir("sqlite_index_1m_synthetic")?;
    let db_path = run_dir.join("isolated_1m_synthetic.sqlite3");
    let base_ns: i64 = 1_795_800_000_000_000_000;
    let step_ns: i64 = 1_000_000; // 1ms ticks

    let cold_build_ms = populate_isolated_synthetic_quotes(&db_path, rows, seed, base_ns, step_ns)?;

    // 1. Semantic truth verification FIRST (before performance timing can pass!)
    let mut checks = Vec::new();
    let check_lo = base_ns + 49_000_000;
    let check_hi = base_ns + (12_051_000_000i64).min(((rows as i64) - 100).max(500) * step_ns);
    let q_res = query_chart_window(
        &db_path,
        "SPOT",
        "BTCUSDT",
        Some(check_lo),
        Some(check_hi),
        480,
        ClockMode::StrategyVisible,
        None,
    )?;
    let (raw_cnt, raw_open, raw_high, raw_low, raw_close) =
        direct_raw_bounds_check(&db_path, "SPOT", "BTCUSDT", check_lo, check_hi)?;
    let q_open = q_res.points.first().map(|p| p.open).unwrap_or(f64::NAN);
    let q_close = q_res.points.last().map(|p| p.close).unwrap_or(f64::NAN);
    let q_high = q_res
        .points
        .iter()
        .map(|p| p.high)
        .fold(f64::NEG_INFINITY, f64::max);
    let q_low = q_res
        .points
        .iter()
        .map(|p| p.low)
        .fold(f64::INFINITY, f64::min);
    let q_sum_cnt: usize = q_res.points.iter().map(|p| p.sample_count).sum();
    let parity_ok = q_res.total_rows_in_window == raw_cnt
        && q_sum_cnt == raw_cnt
        && (q_open - raw_open).abs() < 1e-9
        && (q_close - raw_close).abs() < 1e-9
        && (q_high - raw_high).abs() < 1e-9
        && (q_low - raw_low).abs() < 1e-9;
    checks.push(SemanticCheckItem {
        name: "half_open_boundary_and_ohlc_parity".to_string(),
        passed: parity_ok,
        detail: format!(
            "rows={}/{} sum_cnt={} open={:.4}/{:.4} high={:.4}/{:.4} low={:.4}/{:.4} close={:.4}/{:.4} used_rollup={}",
            q_res.total_rows_in_window, raw_cnt, q_sum_cnt, q_open, raw_open, q_high, raw_high, q_low, raw_low, q_close, raw_close, q_res.used_rollup
        ),
    });

    let source_ok = q_res
        .points
        .iter()
        .all(|p| p.source == "SYNTHETIC_BENCHMARK" && p.volume == 0.0);
    checks.push(SemanticCheckItem {
        name: "source_tag_and_zero_quote_volume".to_string(),
        passed: source_ok,
        detail: format!("checked {} returned buckets", q_res.points.len()),
    });

    let semantic_verified = checks.iter().all(|c| c.passed);

    // 2. Measure 25 zoom queries (sample 0 is cold first query, 1..25 are warm queries)
    let mut latencies = Vec::with_capacity(25);
    let span = (rows as i64) * step_ns;
    for k in 0..25 {
        let win_lo = base_ns + ((k * 37) % 700) * (span / 1000) + 49_000_000;
        let win_hi = (win_lo + span / 5).min(base_ns + span);
        let res = query_chart_window(
            &db_path,
            "SPOT",
            "BTCUSDT",
            Some(win_lo),
            Some(win_hi),
            600,
            ClockMode::StrategyVisible,
            None,
        )?;
        latencies.push(res.query_ms);
    }
    let stats = summarize_samples(latencies);
    let within_budget = semantic_verified && cold_build_ms <= 3000.0 && stats.p95_ms <= 300.0;

    let report = BenchmarkReport {
        run_id: run_id.clone(),
        suite: "sqlite_index_1m_synthetic".to_string(),
        data_origin: "SYNTHETIC_BENCHMARK".to_string(),
        generator_seed: Some(seed),
        generator_distribution: Some(
            "SplitMix64 uniform random walk step U[-0.2, 0.2] from 65000.0, 1ms interval, 2% injected GAP".to_string(),
        ),
        isolation_dir: run_dir.to_string_lossy().to_string(),
        readonly_input: None,
        total_rows: rows,
        cold_build_ms,
        throughput_mb_per_s: None,
        query_stats: stats,
        semantic_verified,
        semantic_checks: checks,
        within_budget,
        budget_note: "Budget: semantic_verified=true AND cold_build_ms<=3000ms AND zoom p95<=300ms (release build)".to_string(),
        environment: collect_env(),
    };
    save_report(&run_dir, &report)?;
    Ok(report)
}

fn run_sqlite_real_jsonl(input_path: Option<&Path>) -> Result<BenchmarkReport, String> {
    let resolved_input: PathBuf = if let Some(p) = input_path {
        p.to_path_buf()
    } else {
        // Auto-discover read-only real Recorder result file if available
        let home = std::env::var_os("HOME")
            .or_else(|| std::env::var_os("USERPROFILE"))
            .map(PathBuf::from)
            .ok_or("未指定 --input 且无法解析 HOME 目录")?;
        let results_dir = home.join("binance-mcp-data").join("results");
        let mut found: Option<PathBuf> = None;
        if let Ok(rd) = fs::read_dir(&results_dir) {
            for ent in rd.flatten() {
                let name = ent.file_name().to_string_lossy().to_string();
                if name.ends_with(".jsonl") && (name.contains("trades_liq_recorder") || name.contains("orderbook_recorder")) {
                    found = Some(ent.path());
                    break;
                }
            }
        }
        found.ok_or_else(|| {
            format!(
                "未指定 --input，且在 {} 中未找到真实 Recorder JSONL 文件",
                results_dir.display()
            )
        })?
    };

    if !resolved_input.is_file() {
        return Err(format!("只读输入文件不存在: {}", resolved_input.display()));
    }

    let (run_id, run_dir) = allocate_isolated_run_dir("sqlite_index_real_jsonl")?;
    let db_path = run_dir.join("isolated_real_jsonl.sqlite3");

    let sha_before = sha256_file(&resolved_input)?;
    let summary = import_real_files_atomic(&db_path, &[resolved_input.clone()], None, None, false)?;
    let sha_after = sha256_file(&resolved_input)?;

    let mut checks = Vec::new();
    checks.push(SemanticCheckItem {
        name: "readonly_input_sha256_unchanged".to_string(),
        passed: sha_before == sha_after,
        detail: format!("sha256_before={} sha256_after={}", &sha_before[..16], &sha_after[..16]),
    });

    let mkt = summary.markets.first().cloned().unwrap_or_else(|| "USD_M".to_string());
    let sym = summary.symbols.first().cloned().unwrap_or_else(|| "BTCUSDT".to_string());
    let mut latencies = Vec::new();

    if summary.trades_inserted > 0 {
        for _ in 0..15 {
            let klines = query_trade_klines(
                &db_path,
                &mkt,
                &sym,
                60_000_000_000,
                None,
                None,
                ClockMode::StrategyVisible,
                None,
            )?;
            latencies.push(klines.query_ms);
        }
        let klines = query_trade_klines(
            &db_path,
            &mkt,
            &sym,
            60_000_000_000,
            None,
            None,
            ClockMode::StrategyVisible,
            None,
        )?;
        checks.push(SemanticCheckItem {
            name: "real_trade_klines_aggregated".to_string(),
            passed: klines.returned_bars > 0 && klines.total_trades_in_window == summary.trades_inserted,
            detail: format!(
                "bars={} trades={} total_volume={:.6}",
                klines.returned_bars, klines.total_trades_in_window, klines.total_volume
            ),
        });
    }

    if summary.l2_frames_inserted > 0 {
        for _ in 0..15 {
            let l2 = query_l2_frames(
                &db_path,
                &mkt,
                &sym,
                None,
                None,
                ClockMode::StrategyVisible,
                None,
                500,
            )?;
            latencies.push(l2.query_ms);
        }
        let l2 = query_l2_frames(
            &db_path,
            &mkt,
            &sym,
            None,
            None,
            ClockMode::StrategyVisible,
            None,
            500,
        )?;
        checks.push(SemanticCheckItem {
            name: "real_l2_frames_loaded".to_string(),
            passed: l2.total_frames_in_window == summary.l2_frames_inserted && !l2.frames.is_empty(),
            detail: format!(
                "frames={} first_bid={} first_ask={}",
                l2.total_frames_in_window,
                l2.frames.first().map(|f| f.best_bid).unwrap_or(0.0),
                l2.frames.first().map(|f| f.best_ask).unwrap_or(0.0)
            ),
        });
    }

    if summary.quotes_inserted > 0 && latencies.is_empty() {
        for _ in 0..15 {
            let cw = query_chart_window(
                &db_path,
                &mkt,
                &sym,
                None,
                None,
                480,
                ClockMode::StrategyVisible,
                None,
            )?;
            latencies.push(cw.query_ms);
        }
    }

    let stats = summarize_samples(latencies);
    let semantic_verified = checks.iter().all(|c| c.passed);
    let total_rows = summary.quotes_inserted + summary.trades_inserted + summary.l2_frames_inserted;
    let within_budget = semantic_verified && stats.p95_ms <= 300.0;

    let report = BenchmarkReport {
        run_id,
        suite: "sqlite_index_real_jsonl".to_string(),
        data_origin: "REAL_FILE_READONLY".to_string(),
        generator_seed: None,
        generator_distribution: None,
        isolation_dir: run_dir.to_string_lossy().to_string(),
        readonly_input: Some(resolved_input.to_string_lossy().to_string()),
        total_rows,
        cold_build_ms: summary.elapsed_ms,
        throughput_mb_per_s: None,
        query_stats: stats,
        semantic_verified,
        semantic_checks: checks,
        within_budget,
        budget_note: "Budget: readonly input untouched + semantic_verified=true + query p95<=300ms".to_string(),
        environment: collect_env(),
    };
    save_report(&run_dir, &report)?;
    Ok(report)
}

fn run_boundary_parity_suite(seed: u64) -> Result<BenchmarkReport, String> {
    let (run_id, run_dir) = allocate_isolated_run_dir("query_window_boundary_parity")?;
    let db_path = run_dir.join("boundary_parity.sqlite3");
    let rows = 30_000usize;
    let base_ns: i64 = 1_795_800_000_000_000_000;
    let step_ns: i64 = 1_000_000; // 30s at 1ms -> >12,000 rows triggers 100ms rollup path

    let cold_build_ms = populate_isolated_synthetic_quotes(&db_path, rows, seed, base_ns, step_ns)?;

    // Inject extreme outlier at base + 12_099_000_000 (just outside [base + 49ms, base + 12.051s))
    {
        let mut conn = Connection::open(&db_path).map_err(|e| format!("open parity db: {e}"))?;
        conn.execute(
            "UPDATE quote_events SET bid = 999999.0, ask = 1000001.0, mid = 1000000.0
             WHERE ts_ns = ?1",
            params![base_ns + 12_099_000_000],
        )
        .map_err(|e| format!("inject outlier: {e}"))?;
        rebuild_quote_rollups(&mut conn)?;
    }

    let mut checks = Vec::new();
    let mut latencies = Vec::new();

    // Check 1: Doc 17 exact counterexample window [base + 49ms, base + 12.051s)
    let lo0 = base_ns + 49_000_000;
    let hi0 = base_ns + 12_051_000_000;
    let res0 = query_chart_window(
        &db_path,
        "SPOT",
        "BTCUSDT",
        Some(lo0),
        Some(hi0),
        60,
        ClockMode::StrategyVisible,
        None,
    )?;
    latencies.push(res0.query_ms);
    let (rc0, ro0, rh0, rl0, rcl0) = direct_raw_bounds_check(&db_path, "SPOT", "BTCUSDT", lo0, hi0)?;
    let qh0 = res0.points.iter().map(|p| p.high).fold(f64::NEG_INFINITY, f64::max);
    let ql0 = res0.points.iter().map(|p| p.low).fold(f64::INFINITY, f64::min);
    let outlier_isolated = qh0 < 900_000.0
        && (qh0 - rh0).abs() < 1e-9
        && (ql0 - rl0).abs() < 1e-9
        && (res0.points.first().unwrap().open - ro0).abs() < 1e-9
        && (res0.points.last().unwrap().close - rcl0).abs() < 1e-9
        && res0.total_rows_in_window == rc0;
    checks.push(SemanticCheckItem {
        name: "doc17_outlier_at_12099ms_isolated".to_string(),
        passed: outlier_isolated,
        detail: format!("query_high={qh0:.4} raw_high={rh0:.4} used_rollup={}", res0.used_rollup),
    });

    // Check 2: 20 random non-aligned sub-100ms windows
    let mut rng = SplitMix64(seed ^ 0xA5A5_5A5A);
    let mut all_random_ok = true;
    for _ in 0..20 {
        let start_ms = (rng.next_u64() % 10_000) as i64;
        let len_ms = 12_500 + (rng.next_u64() % 6_000) as i64;
        let lo = base_ns + start_ms * 1_000_000 + 17_000_000;
        let hi = (lo + len_ms * 1_000_000 + 33_000_000).min(base_ns + (rows as i64) * step_ns);
        let q = query_chart_window(
            &db_path,
            "SPOT",
            "BTCUSDT",
            Some(lo),
            Some(hi),
            80,
            ClockMode::StrategyVisible,
            None,
        )?;
        latencies.push(q.query_ms);
        let (rc, ro, rh, rl, rcl) = direct_raw_bounds_check(&db_path, "SPOT", "BTCUSDT", lo, hi)?;
        let qh = q.points.iter().map(|p| p.high).fold(f64::NEG_INFINITY, f64::max);
        let ql = q.points.iter().map(|p| p.low).fold(f64::INFINITY, f64::min);
        let ok = q.total_rows_in_window == rc
            && (qh - rh).abs() < 1e-9
            && (ql - rl).abs() < 1e-9
            && (q.points.first().unwrap().open - ro).abs() < 1e-9
            && (q.points.last().unwrap().close - rcl).abs() < 1e-9;
        if !ok {
            all_random_ok = false;
        }
    }
    checks.push(SemanticCheckItem {
        name: "twenty_random_unaligned_windows_zero_drift".to_string(),
        passed: all_random_ok,
        detail: "20 random sub-100ms offset windows compared against direct raw SQLite scan".to_string(),
    });

    let semantic_verified = checks.iter().all(|c| c.passed);
    let stats = summarize_samples(latencies);
    let report = BenchmarkReport {
        run_id,
        suite: "query_window_boundary_parity".to_string(),
        data_origin: "SYNTHETIC_BENCHMARK".to_string(),
        generator_seed: Some(seed),
        generator_distribution: Some("30k 1ms synthetic ticks + 1e6 outlier at base+12.099s".to_string()),
        isolation_dir: run_dir.to_string_lossy().to_string(),
        readonly_input: None,
        total_rows: rows,
        cold_build_ms,
        throughput_mb_per_s: None,
        query_stats: stats,
        semantic_verified,
        semantic_checks: checks,
        within_budget: semantic_verified,
        budget_note: "Budget: 100% zero-drift parity between 100ms rollup path and raw scan".to_string(),
        environment: collect_env(),
    };
    save_report(&run_dir, &report)?;
    Ok(report)
}

fn run_chunk_sha256_throughput(seed: u64) -> Result<BenchmarkReport, String> {
    let (run_id, run_dir) = allocate_isolated_run_dir("chunk_sha256_throughput")?;
    let payload_size = 4 * 1024 * 1024usize; // 4 MiB per file * 8 files = 32 MiB
    let file_count = 8usize;
    let mut files = Vec::with_capacity(file_count);
    let mut expected_shas = Vec::with_capacity(file_count);

    let mut rng = SplitMix64(seed);
    let t_gen = Instant::now();
    for idx in 0..file_count {
        let p = run_dir.join(format!("chunk_{idx}.raw.zst"));
        let mut buf = vec![0u8; payload_size];
        // Zstd magic + pseudo-random payload
        buf[0..4].copy_from_slice(&[0x28, 0xB5, 0x2F, 0xFD]);
        for chunk in buf[4..].chunks_mut(8) {
            let v = rng.next_u64().to_le_bytes();
            let n = chunk.len();
            chunk.copy_from_slice(&v[..n]);
        }
        let sha = hex::encode(Sha256::digest(&buf));
        fs::write(&p, &buf).map_err(|e| format!("write sha bench chunk: {e}"))?;
        files.push(p);
        expected_shas.push(sha);
    }
    let gen_ms = t_gen.elapsed().as_secs_f64() * 1000.0;

    let mut latencies = Vec::with_capacity(file_count);
    let mut all_matched = true;
    let t_hash = Instant::now();
    for (p, exp) in files.iter().zip(expected_shas.iter()) {
        let s0 = Instant::now();
        let got = sha256_file(p)?;
        latencies.push(s0.elapsed().as_secs_f64() * 1000.0);
        if &got != exp {
            all_matched = false;
        }
    }
    let total_hash_s = t_hash.elapsed().as_secs_f64().max(1e-9);
    let total_mb = ((payload_size * file_count) as f64) / (1024.0 * 1024.0);
    let mb_per_s = total_mb / total_hash_s;

    // Tamper check: flip 1 byte keeping same length
    let tamper_path = run_dir.join("tampered.raw.zst");
    let mut tampered = fs::read(&files[0]).map_err(|e| format!("read tamper: {e}"))?;
    tampered[128] ^= 0xFF;
    fs::write(&tamper_path, &tampered).map_err(|e| format!("write tamper: {e}"))?;
    let tamper_sha = sha256_file(&tamper_path)?;
    let tamper_caught = tamper_sha != expected_shas[0];

    let checks = vec![
        SemanticCheckItem {
            name: "all_chunks_sha256_verified".to_string(),
            passed: all_matched,
            detail: format!("verified {file_count} chunks ({total_mb:.1} MiB)"),
        },
        SemanticCheckItem {
            name: "same_length_1bit_corruption_caught".to_string(),
            passed: tamper_caught,
            detail: format!(
                "expected={} tampered={}",
                &expected_shas[0][..16],
                &tamper_sha[..16]
            ),
        },
    ];
    let semantic_verified = checks.iter().all(|c| c.passed);
    let stats = summarize_samples(latencies);
    let report = BenchmarkReport {
        run_id,
        suite: "chunk_sha256_throughput".to_string(),
        data_origin: "SYNTHETIC_BENCHMARK".to_string(),
        generator_seed: Some(seed),
        generator_distribution: Some("8 x 4 MiB SplitMix64 blobs with Zstd header".to_string()),
        isolation_dir: run_dir.to_string_lossy().to_string(),
        readonly_input: None,
        total_rows: file_count,
        cold_build_ms: gen_ms,
        throughput_mb_per_s: Some(mb_per_s),
        query_stats: stats,
        semantic_verified,
        semantic_checks: checks,
        within_budget: semantic_verified && mb_per_s >= 50.0,
        budget_note: "Budget: semantic_verified=true AND SHA-256 streaming >= 50 MB/s".to_string(),
        environment: collect_env(),
    };
    save_report(&run_dir, &report)?;
    Ok(report)
}

fn save_report(run_dir: &Path, report: &BenchmarkReport) -> Result<(), String> {
    let report_path = run_dir.join("report.json");
    let raw = serde_json::to_string_pretty(report).map_err(|e| format!("serialize report: {e}"))?;
    fs::write(&report_path, raw).map_err(|e| format!("write report: {e}"))?;
    Ok(())
}

pub fn load_report(run_id: &str) -> Result<BenchmarkReport, String> {
    let root = benchmarks_root_dir();
    let target_dir = if run_id == "latest" {
        let mut dirs: Vec<(std::time::SystemTime, PathBuf)> = Vec::new();
        if let Ok(rd) = fs::read_dir(&root) {
            for ent in rd.flatten() {
                let p = ent.path();
                if p.join("report.json").is_file() {
                    if let Ok(md) = fs::metadata(p.join("report.json")) {
                        if let Ok(mt) = md.modified() {
                            dirs.push((mt, p));
                        }
                    }
                }
            }
        }
        dirs.sort_by(|a, b| b.0.cmp(&a.0));
        dirs.first()
            .map(|(_, p)| p.clone())
            .ok_or_else(|| format!("未在 {} 中找到任何历史基准报告", root.display()))?
    } else {
        // Prevent path traversal
        if run_id.contains('/') || run_id.contains('\\') || run_id.contains("..") {
            return Err("非法的 run_id".to_string());
        }
        root.join(run_id)
    };
    let raw = fs::read_to_string(target_dir.join("report.json"))
        .map_err(|e| format!("读取报告失败: {e}"))?;
    serde_json::from_str(&raw).map_err(|e| format!("解析报告失败: {e}"))
}

pub fn run_suite(
    suite: &str,
    readonly_input: Option<&Path>,
    rows_override: Option<usize>,
    seed_override: Option<u64>,
) -> Result<BenchmarkReport, String> {
    let seed = seed_override.unwrap_or(20261201);
    match suite.trim() {
        "sqlite_index_1m_synthetic" => {
            let rows = rows_override.unwrap_or(1_000_000).clamp(1_000, 2_000_000);
            run_sqlite_1m_synthetic(rows, seed)
        }
        "sqlite_index_real_jsonl" => run_sqlite_real_jsonl(readonly_input),
        "query_window_boundary_parity" => run_boundary_parity_suite(seed),
        "chunk_sha256_throughput" => run_chunk_sha256_throughput(seed),
        other => Err(format!(
            "未知的独立 benchmark 套件: {other}（可用: sqlite_index_1m_synthetic, sqlite_index_real_jsonl, query_window_boundary_parity, chunk_sha256_throughput）"
        )),
    }
}
