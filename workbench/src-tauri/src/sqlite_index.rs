//! Rebuildable local SQLite v2 read index & exact-window query engine for real market data.
//!
//! Guarantees (M-NT4.6 Work Package A):
//! - Zero synthetic market data generation in production code paths.
//! - Partitioned per `(canonical_data_root_hash, revision_id)` under local app cache.
//! - Atomic build into a staging SQLite file followed by swap, keeping previous readable index intact.
//! - Legacy v1 indexes (`replay_ticks` without `schema_version = 2`) are explicitly rejected with
//!   `LEGACY_REBUILD_REQUIRED` rather than returning stale or fake rows.
//! - Half-open `[start_ns, end_ns)` query bounds + `visible_cutoff_ns` prefix guard (`ts <= cutoff`).
//! - 100ms rollup acceleration ONLY reads buckets strictly contained inside `[lo, hi)`, falling back
//!   to raw `quote_events` for left/right partial boundary fragments so rollup & raw scan match bit-for-bit.
//! - Separate tracks: `quote_mid` (quotes/BBO/L2 top-of-book, `volume = 0`), `trade_klines` (standard
//!   OHLCV aggregated strictly from deduplicated `agg_trade_id` trade rows), and `l2_frames` (full L2 depth).

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

pub const INDEX_SCHEMA_VERSION: &str = "2";
const ROLLUP_BUCKET_NS: i64 = 100_000_000; // 100ms
const ROLLUP_THRESHOLD_ROWS: i64 = 12_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClockMode {
    StrategyVisible,
    ExchangeDiagnostic,
}

impl ClockMode {
    pub fn parse(raw: Option<&str>) -> Self {
        match raw.unwrap_or("strategy_visible").trim().to_ascii_lowercase().as_str() {
            "exchange" | "exchange_diagnostic" | "event" | "exch" => Self::ExchangeDiagnostic,
            _ => Self::StrategyVisible,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::StrategyVisible => "strategy_visible",
            Self::ExchangeDiagnostic => "exchange_diagnostic",
        }
    }

    fn ts_column(&self) -> &'static str {
        match self {
            Self::StrategyVisible => "ts_ns",
            Self::ExchangeDiagnostic => "exch_ts_ns",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayBarPoint {
    pub ts_ns: String,
    pub last_ts_ns: String,
    pub ts_rel_s: f64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub avg_mid: f64,
    pub bid: f64,
    pub ask: f64,
    pub volume: f64,
    pub sample_count: usize,
    pub health: i64, // 1 = LIVE/SYNCHRONIZED, 0 = GAP/STALE
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChartWindowResponse {
    pub status: String,
    pub track_kind: String,
    pub clock_mode: String,
    pub market: String,
    pub symbol: String,
    pub t0_ns: String,
    pub t1_ns: String,
    pub visible_cutoff_ns: Option<String>,
    pub total_rows_in_window: usize,
    pub returned_buckets: usize,
    pub query_ms: f64,
    pub used_rollup: bool,
    pub warning: Option<String>,
    pub points: Vec<ReplayBarPoint>,
    pub gap_segments: Vec<(String, String)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeKlineBar {
    pub open_ts_ns: String,
    pub close_ts_ns: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub buy_volume: f64,
    pub sell_volume: f64,
    pub trade_count: usize,
    pub is_forming: bool,
    pub health: i64,
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeKlinesResponse {
    pub status: String,
    pub track_kind: String,
    pub clock_mode: String,
    pub market: String,
    pub symbol: String,
    pub interval_ns: String,
    pub t0_ns: String,
    pub t1_ns: String,
    pub visible_cutoff_ns: Option<String>,
    pub total_trades_in_window: usize,
    pub total_volume: f64,
    pub returned_bars: usize,
    pub query_ms: f64,
    pub warning: Option<String>,
    pub bars: Vec<TradeKlineBar>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct L2FrameRecord {
    pub ts_ns: String,
    pub exch_ts_ns: String,
    pub update_id: String,
    pub best_bid: f64,
    pub best_ask: f64,
    pub mid: f64,
    pub spread: f64,
    pub imb5: f64,
    pub imb10: f64,
    pub bids: Vec<[f64; 2]>,
    pub asks: Vec<[f64; 2]>,
    pub health: i64,
    pub source: String,
    pub source_chunk_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct L2FramesResponse {
    pub status: String,
    pub clock_mode: String,
    pub market: String,
    pub symbol: String,
    pub t0_ns: String,
    pub t1_ns: String,
    pub visible_cutoff_ns: Option<String>,
    pub total_frames_in_window: usize,
    pub returned_frames: usize,
    pub query_ms: f64,
    pub warning: Option<String>,
    pub frames: Vec<L2FrameRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecentTradeRecord {
    pub agg_trade_id: String,
    pub ts_ns: String,
    pub exch_ts_ns: String,
    pub price: f64,
    pub qty: f64,
    pub buyer_is_maker: bool,
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecentTradesResponse {
    pub status: String,
    pub clock_mode: String,
    pub market: String,
    pub symbol: String,
    pub visible_cutoff_ns: Option<String>,
    pub trades: Vec<RecentTradeRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexImportSummary {
    pub status: String,
    pub index_path: String,
    pub schema_version: String,
    pub files_imported: Vec<String>,
    pub quotes_inserted: usize,
    pub trades_inserted: usize,
    pub trades_deduplicated: usize,
    pub l2_frames_inserted: usize,
    pub markets: Vec<String>,
    pub symbols: Vec<String>,
    pub elapsed_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexInventory {
    pub status: String,
    pub index_path: String,
    pub schema_version: Option<String>,
    pub markets: Vec<String>,
    pub symbols: Vec<String>,
    pub quotes_count: usize,
    pub trades_count: usize,
    pub l2_frames_count: usize,
    pub min_ts_ns: Option<String>,
    pub max_ts_ns: Option<String>,
    pub warning: Option<String>,
}

pub fn normalize_market(raw: &str) -> String {
    let lower = raw.trim().to_ascii_lowercase();
    match lower.as_str() {
        "um_perpetual" | "usdm" | "usd_m" | "usd-m" | "futures_usdm" | "um" | "futures" => {
            "USD_M".to_string()
        }
        "cm_perpetual" | "coinm" | "coin_m" | "coin-m" | "futures_coinm" | "cm" => {
            "COIN_M".to_string()
        }
        "spot" => "SPOT".to_string(),
        "" => "USD_M".to_string(),
        other => other.to_ascii_uppercase(),
    }
}

pub fn default_app_cache_dir() -> PathBuf {
    if let Some(custom) = std::env::var_os("BINANCE_WORKBENCH_CACHE_DIR") {
        let p = PathBuf::from(custom);
        if !p.as_os_str().is_empty() {
            return p;
        }
    }
    if cfg!(target_os = "macos") {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home)
                .join("Library")
                .join("Caches")
                .join("BinanceResearchWorkbench");
        }
    } else if cfg!(windows) {
        if let Some(local) = std::env::var_os("LOCALAPPDATA") {
            return PathBuf::from(local)
                .join("BinanceResearchWorkbench")
                .join("Cache");
        }
    } else if let Some(xdg) = std::env::var_os("XDG_CACHE_HOME") {
        return PathBuf::from(xdg).join("BinanceResearchWorkbench");
    } else if let Some(home) = std::env::var_os("HOME") {
        return PathBuf::from(home)
            .join(".cache")
            .join("BinanceResearchWorkbench");
    }
    std::env::temp_dir().join("BinanceResearchWorkbenchCache")
}

pub fn resolve_partitioned_index_path(
    cache_base: &Path,
    data_root: &Path,
    revision_id: Option<&str>,
) -> PathBuf {
    let canonical = fs::canonicalize(data_root).unwrap_or_else(|_| data_root.to_path_buf());
    let rev = revision_id.unwrap_or("unversioned");
    let mut hasher = Sha256::new();
    hasher.update(canonical.to_string_lossy().as_bytes());
    hasher.update(b"::");
    hasher.update(rev.as_bytes());
    let digest = hex::encode(hasher.finalize());
    let safe_rev: String = rev
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .take(32)
        .collect();
    cache_base
        .join("indexes")
        .join(format!("idx_v2_{}_{}.sqlite3", &digest[..16], safe_rev))
}

pub fn init_index_db(db_path: &Path) -> Result<Connection, String> {
    if let Some(parent) = db_path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("create index dir: {e}"))?;
    }
    let conn = Connection::open(db_path).map_err(|e| format!("open sqlite index: {e}"))?;
    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA temp_store = MEMORY;
        CREATE TABLE IF NOT EXISTS index_meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS quote_events (
            market TEXT NOT NULL,
            symbol TEXT NOT NULL,
            ts_ns INTEGER NOT NULL,
            exch_ts_ns INTEGER NOT NULL,
            bid REAL NOT NULL,
            ask REAL NOT NULL,
            mid REAL NOT NULL,
            health INTEGER NOT NULL,
            source TEXT NOT NULL,
            source_file TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS trade_events (
            market TEXT NOT NULL,
            symbol TEXT NOT NULL,
            agg_trade_id TEXT NOT NULL,
            ts_ns INTEGER NOT NULL,
            exch_ts_ns INTEGER NOT NULL,
            price REAL NOT NULL,
            qty REAL NOT NULL,
            buyer_is_maker INTEGER NOT NULL,
            health INTEGER NOT NULL,
            source TEXT NOT NULL,
            source_file TEXT NOT NULL,
            PRIMARY KEY (market, symbol, agg_trade_id)
        );
        CREATE TABLE IF NOT EXISTS orderbook_frames (
            market TEXT NOT NULL,
            symbol TEXT NOT NULL,
            ts_ns INTEGER NOT NULL,
            exch_ts_ns INTEGER NOT NULL,
            update_id INTEGER NOT NULL,
            best_bid REAL NOT NULL,
            best_ask REAL NOT NULL,
            mid REAL NOT NULL,
            spread REAL NOT NULL,
            imb5 REAL NOT NULL,
            imb10 REAL NOT NULL,
            bids_json TEXT NOT NULL,
            asks_json TEXT NOT NULL,
            health INTEGER NOT NULL,
            source TEXT NOT NULL,
            source_chunk_id TEXT NOT NULL,
            source_file TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS quote_rollup_100ms (
            market TEXT NOT NULL,
            symbol TEXT NOT NULL,
            clock_mode TEXT NOT NULL,
            bucket_ns INTEGER NOT NULL,
            first_ts INTEGER NOT NULL,
            last_ts INTEGER NOT NULL,
            first_mid REAL NOT NULL,
            last_mid REAL NOT NULL,
            low_mid REAL NOT NULL,
            high_mid REAL NOT NULL,
            sum_bid REAL NOT NULL,
            sum_ask REAL NOT NULL,
            sum_mid REAL NOT NULL,
            min_health INTEGER NOT NULL,
            row_count INTEGER NOT NULL,
            sample_source TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_quote_mkt_sym_ts
            ON quote_events (market, symbol, ts_ns);
        CREATE INDEX IF NOT EXISTS idx_quote_mkt_sym_exch
            ON quote_events (market, symbol, exch_ts_ns);
        CREATE INDEX IF NOT EXISTS idx_trade_mkt_sym_ts
            ON trade_events (market, symbol, ts_ns);
        CREATE INDEX IF NOT EXISTS idx_trade_mkt_sym_exch
            ON trade_events (market, symbol, exch_ts_ns);
        CREATE INDEX IF NOT EXISTS idx_l2_mkt_sym_ts
            ON orderbook_frames (market, symbol, ts_ns);
        CREATE INDEX IF NOT EXISTS idx_l2_mkt_sym_exch
            ON orderbook_frames (market, symbol, exch_ts_ns);
        CREATE INDEX IF NOT EXISTS idx_qrollup_mkt_sym_clk_bkt
            ON quote_rollup_100ms (market, symbol, clock_mode, bucket_ns);
        ",
    )
    .map_err(|e| format!("init schema v2: {e}"))?;
    conn.execute(
        "INSERT OR REPLACE INTO index_meta (key, value) VALUES ('schema_version', ?1)",
        params![INDEX_SCHEMA_VERSION],
    )
    .map_err(|e| format!("write schema_version: {e}"))?;
    Ok(conn)
}

#[derive(Debug, PartialEq, Eq)]
pub enum SchemaCheck {
    Missing,
    ValidV2,
    LegacyV1(String),
}

pub fn check_index_schema(db_path: &Path) -> Result<SchemaCheck, String> {
    if !db_path.is_file() {
        return Ok(SchemaCheck::Missing);
    }
    let conn = Connection::open(db_path).map_err(|e| format!("open sqlite index: {e}"))?;
    let has_meta: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='index_meta'",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);
    if has_meta == 0 {
        let has_legacy: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='replay_ticks'",
                [],
                |r| r.get(0),
            )
            .unwrap_or(0);
        if has_legacy > 0 {
            return Ok(SchemaCheck::LegacyV1(
                "旧索引需从原档重建：检测到历史 v1 replay_ticks 表（可能含合成数据），已拒绝读取。".to_string(),
            ));
        }
        return Ok(SchemaCheck::LegacyV1(
            "旧索引需从原档重建：缺少 schema_version=2 元数据。".to_string(),
        ));
    }
    let version: Option<String> = conn
        .query_row(
            "SELECT value FROM index_meta WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| format!("read schema_version: {e}"))?;
    if version.as_deref() == Some(INDEX_SCHEMA_VERSION) {
        Ok(SchemaCheck::ValidV2)
    } else {
        Ok(SchemaCheck::LegacyV1(format!(
            "旧索引需从原档重建：检测到不兼容索引版本 {:?}。",
            version
        )))
    }
}

fn parse_i64_val(v: Option<&serde_json::Value>) -> Option<i64> {
    let val = v?;
    if let Some(i) = val.as_i64() {
        return Some(i);
    }
    if let Some(u) = val.as_u64() {
        return i64::try_from(u).ok();
    }
    if let Some(s) = val.as_str() {
        return s.trim().parse::<i64>().ok();
    }
    None
}

fn parse_f64_val(v: Option<&serde_json::Value>) -> Option<f64> {
    let val = v?;
    if let Some(f) = val.as_f64() {
        return if f.is_finite() { Some(f) } else { None };
    }
    if let Some(s) = val.as_str() {
        let parsed = s.trim().parse::<f64>().ok()?;
        return if parsed.is_finite() { Some(parsed) } else { None };
    }
    None
}

fn parse_levels(val: Option<&serde_json::Value>) -> Vec<[f64; 2]> {
    let Some(arr) = val.and_then(|v| v.as_array()) else {
        return vec![];
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        if let Some(pair) = item.as_array() {
            if pair.len() >= 2 {
                if let (Some(p), Some(q)) = (parse_f64_val(pair.first()), parse_f64_val(pair.get(1)))
                {
                    out.push([p, q]);
                }
            }
        }
    }
    out
}

fn compute_imbalance(bids: &[[f64; 2]], asks: &[[f64; 2]], depth: usize) -> f64 {
    let b: f64 = bids.iter().take(depth).map(|x| x[1]).sum();
    let a: f64 = asks.iter().take(depth).map(|x| x[1]).sum();
    let denom = b + a;
    if denom <= 0.0 {
        0.0
    } else {
        (b - a) / denom
    }
}

fn health_from_state_str(state: Option<&str>) -> i64 {
    match state.unwrap_or("SYNCHRONIZED").trim().to_ascii_uppercase().as_str() {
        "LIVE" | "SYNCHRONIZED" | "HEALTHY" | "OK" | "" => 1,
        _ => 0,
    }
}

fn infer_market_from_path(path: &Path) -> String {
    let lower = path.to_string_lossy().to_ascii_lowercase();
    if lower.contains("spot") {
        "SPOT".to_string()
    } else if lower.contains("coinm") || lower.contains("coin_m") || lower.contains("cm_") {
        "COIN_M".to_string()
    } else {
        "USD_M".to_string()
    }
}

/// Rebuild 100ms rollups for both `strategy_visible` and `exchange_diagnostic` clocks inside a transaction.
pub fn rebuild_quote_rollups(conn: &mut Connection) -> Result<(), String> {
    let tx = conn.transaction().map_err(|e| format!("begin rollup tx: {e}"))?;
    tx.execute("DELETE FROM quote_rollup_100ms", [])
        .map_err(|e| format!("clear quote_rollup_100ms: {e}"))?;

    for mode in [ClockMode::StrategyVisible, ClockMode::ExchangeDiagnostic] {
        let ts_col = mode.ts_column();
        let sql = format!(
            "SELECT market, symbol, {ts_col}, bid, ask, mid, health, source
             FROM quote_events
             ORDER BY market ASC, symbol ASC, {ts_col} ASC, rowid ASC"
        );
        struct RollupRow {
            market: String,
            symbol: String,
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
            sample_source: String,
        }
        let mut rollups: Vec<RollupRow> = Vec::new();
        {
            let mut stmt = tx.prepare(&sql).map_err(|e| format!("prep rollup scan: {e}"))?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, f64>(3)?,
                        r.get::<_, f64>(4)?,
                        r.get::<_, f64>(5)?,
                        r.get::<_, i64>(6)?,
                        r.get::<_, String>(7)?,
                    ))
                })
                .map_err(|e| format!("scan quote_events: {e}"))?;

            let mut cur: Option<RollupRow> = None;
            for item in rows {
                let (mkt, sym, ts, bid, ask, mid, health, src) =
                    item.map_err(|e| format!("read quote row: {e}"))?;
                let bkt = ts.div_euclid(ROLLUP_BUCKET_NS) * ROLLUP_BUCKET_NS;
                let same_bucket = cur
                    .as_ref()
                    .map(|c| c.bucket_ns == bkt && c.market == mkt && c.symbol == sym)
                    .unwrap_or(false);
                if same_bucket {
                    let c = cur.as_mut().unwrap();
                    c.last_ts = ts;
                    c.last_mid = mid;
                    if mid < c.low_mid {
                        c.low_mid = mid;
                    }
                    if mid > c.high_mid {
                        c.high_mid = mid;
                    }
                    c.sum_bid += bid;
                    c.sum_ask += ask;
                    c.sum_mid += mid;
                    if health < c.min_health {
                        c.min_health = health;
                    }
                    c.row_count += 1;
                } else {
                    if let Some(prev) = cur.take() {
                        rollups.push(prev);
                    }
                    cur = Some(RollupRow {
                        market: mkt,
                        symbol: sym,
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
                        sample_source: src,
                    });
                }
            }
            if let Some(prev) = cur.take() {
                rollups.push(prev);
            }
        }
        {
            let mut ins = tx
                .prepare_cached(
                    "INSERT INTO quote_rollup_100ms
                     (market, symbol, clock_mode, bucket_ns, first_ts, last_ts, first_mid, last_mid,
                      low_mid, high_mid, sum_bid, sum_ask, sum_mid, min_health, row_count, sample_source)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
                )
                .map_err(|e| format!("prep rollup insert: {e}"))?;
            let clk = mode.as_str();
            for r in rollups {
                ins.execute(params![
                    r.market,
                    r.symbol,
                    clk,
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
                    r.row_count,
                    r.sample_source
                ])
                .map_err(|e| format!("insert rollup row: {e}"))?;
            }
        }
    }
    tx.commit().map_err(|e| format!("commit rollups: {e}"))?;
    Ok(())
}

/// Atomically builds a fresh v2 SQLite index from one or more real exported JSONL/CSV files
/// (or frozen `bq_research` `events.jsonl`) using a staging database + atomic swap.
/// If `append_existing` is true and the existing DB is a valid v2 index, copies it to staging first.
pub fn import_real_files_atomic(
    target_db_path: &Path,
    files: &[PathBuf],
    market_override: Option<&str>,
    symbol_override: Option<&str>,
    append_existing: bool,
) -> Result<IndexImportSummary, String> {
    let t0 = Instant::now();
    if files.is_empty() {
        return Err("未提供可导入的真实数据文件。".to_string());
    }
    for f in files {
        if !f.is_file() {
            return Err(format!("真实数据文件不存在: {}", f.display()));
        }
    }
    if let Some(parent) = target_db_path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("create index parent dir: {e}"))?;
    }

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let staging_path = target_db_path.with_extension(format!(
        "sqlite3.staging.{}.{}",
        std::process::id(),
        nanos
    ));

    // If appending to an existing valid v2 DB, snapshot it into staging first so original remains untouched on error.
    if append_existing && matches!(check_index_schema(target_db_path)?, SchemaCheck::ValidV2) {
        let src_conn =
            Connection::open(target_db_path).map_err(|e| format!("open existing index: {e}"))?;
        let _ = src_conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        drop(src_conn);
        fs::copy(target_db_path, &staging_path)
            .map_err(|e| format!("copy existing index to staging: {e}"))?;
    }

    let build_result: Result<(usize, usize, usize, usize, Vec<String>, Vec<String>), String> =
        (|| {
            let mut conn = init_index_db(&staging_path)?;
            conn.execute_batch("PRAGMA synchronous = OFF; PRAGMA cache_size = -65536;")
                .map_err(|e| format!("prep staging pragmas: {e}"))?;

            let mut quotes_inserted = 0usize;
            let mut trades_inserted = 0usize;
            let mut trades_deduplicated = 0usize;
            let mut l2_frames_inserted = 0usize;

            let tx = conn.transaction().map_err(|e| format!("begin import tx: {e}"))?;
            {
                let mut quote_stmt = tx
                    .prepare_cached(
                        "INSERT INTO quote_events
                         (market, symbol, ts_ns, exch_ts_ns, bid, ask, mid, health, source, source_file)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                    )
                    .map_err(|e| format!("prep quote insert: {e}"))?;
                let mut trade_stmt = tx
                    .prepare_cached(
                        "INSERT OR IGNORE INTO trade_events
                         (market, symbol, agg_trade_id, ts_ns, exch_ts_ns, price, qty, buyer_is_maker, health, source, source_file)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                    )
                    .map_err(|e| format!("prep trade insert: {e}"))?;
                let mut l2_stmt = tx
                    .prepare_cached(
                        "INSERT INTO orderbook_frames
                         (market, symbol, ts_ns, exch_ts_ns, update_id, best_bid, best_ask, mid, spread, imb5, imb10,
                          bids_json, asks_json, health, source, source_chunk_id, source_file)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
                    )
                    .map_err(|e| format!("prep l2 insert: {e}"))?;

                for file_path in files {
                    let ext = file_path
                        .extension()
                        .and_then(|s| s.to_str())
                        .unwrap_or("")
                        .to_ascii_lowercase();
                    let src_file_str = file_path.to_string_lossy().to_string();
                    let fallback_mkt = market_override
                        .map(normalize_market)
                        .unwrap_or_else(|| infer_market_from_path(file_path));
                    let fallback_sym = symbol_override
                        .map(|s| s.trim().to_ascii_uppercase())
                        .unwrap_or_else(|| "BTCUSDT".to_string());

                    let file = File::open(file_path)
                        .map_err(|e| format!("open {}: {e}", file_path.display()))?;
                    let reader = BufReader::new(file);

                    if ext == "csv" {
                        let mut lines = reader.lines();
                        let Some(Ok(header_line)) = lines.next() else {
                            continue;
                        };
                        let cols: Vec<String> = header_line
                            .split(',')
                            .map(|c| c.trim().to_ascii_lowercase())
                            .collect();
                        let col_idx = |names: &[&str]| -> Option<usize> {
                            for n in names {
                                if let Some(pos) = cols.iter().position(|c| c == n) {
                                    return Some(pos);
                                }
                            }
                            None
                        };
                        let idx_ts = col_idx(&["receive_time_utc_ns", "ts_recv_ns", "ts_ns", "timestamp_ns"]);
                        let idx_exch = col_idx(&["event_time_utc_ns", "ts_event_ns", "trade_time_utc_ns", "exch_ts_ns"]);
                        let idx_bid = col_idx(&["best_bid", "bid_price", "bid", "bid_0_px"]);
                        let idx_ask = col_idx(&["best_ask", "ask_price", "ask", "ask_0_px"]);
                        let idx_mid = col_idx(&["mid_price", "mid"]);
                        let idx_mkt = col_idx(&["market"]);
                        let idx_sym = col_idx(&["symbol"]);
                        let idx_src = col_idx(&["source"]);
                        let idx_state = col_idx(&["state", "health"]);

                        let (Some(i_ts), Some(i_bid), Some(i_ask)) = (idx_ts, idx_bid, idx_ask) else {
                            continue;
                        };
                        for line in lines.flatten() {
                            let trimmed = line.trim();
                            if trimmed.is_empty() {
                                continue;
                            }
                            let parts: Vec<&str> = trimmed.split(',').collect();
                            let ts = match parts.get(i_ts).and_then(|s| s.trim().parse::<i64>().ok()) {
                                Some(v) => v,
                                None => continue,
                            };
                            let exch_ts = idx_exch
                                .and_then(|i| parts.get(i))
                                .and_then(|s| s.trim().parse::<i64>().ok())
                                .unwrap_or(ts);
                            let bid = match parts.get(i_bid).and_then(|s| s.trim().parse::<f64>().ok()) {
                                Some(v) if v.is_finite() => v,
                                _ => continue,
                            };
                            let ask = match parts.get(i_ask).and_then(|s| s.trim().parse::<f64>().ok()) {
                                Some(v) if v.is_finite() => v,
                                _ => continue,
                            };
                            let mid = idx_mid
                                .and_then(|i| parts.get(i))
                                .and_then(|s| s.trim().parse::<f64>().ok())
                                .filter(|v| v.is_finite())
                                .unwrap_or(0.5 * (bid + ask));
                            let mkt = market_override
                                .map(normalize_market)
                                .or_else(|| idx_mkt.and_then(|i| parts.get(i)).map(|s| normalize_market(s)))
                                .unwrap_or_else(|| fallback_mkt.clone());
                            let sym = symbol_override
                                .map(|s| s.trim().to_ascii_uppercase())
                                .or_else(|| idx_sym.and_then(|i| parts.get(i)).map(|s| s.trim().to_ascii_uppercase()))
                                .filter(|s| !s.is_empty())
                                .unwrap_or_else(|| fallback_sym.clone());
                            let src = idx_src
                                .and_then(|i| parts.get(i))
                                .map(|s| s.trim().to_string())
                                .filter(|s| !s.is_empty())
                                .unwrap_or_else(|| "exported_csv".to_string());
                            let health = health_from_state_str(idx_state.and_then(|i| parts.get(i).copied()));
                            quote_stmt
                                .execute(params![
                                    mkt,
                                    sym,
                                    ts,
                                    exch_ts,
                                    bid,
                                    ask,
                                    mid,
                                    health,
                                    src,
                                    src_file_str
                                ])
                                .map_err(|e| format!("insert csv quote: {e}"))?;
                            quotes_inserted += 1;
                        }
                        continue;
                    }

                    // JSONL / NDJSON parser
                    for (line_idx, line_res) in reader.lines().enumerate() {
                        let line = match line_res {
                            Ok(l) => l,
                            Err(_) => continue,
                        };
                        let trimmed = line.trim();
                        if trimmed.is_empty() || !trimmed.starts_with('{') {
                            continue;
                        }
                        let obj: serde_json::Value = match serde_json::from_str(trimmed) {
                            Ok(v) => v,
                            Err(_) => continue,
                        };

                        let mkt = market_override
                            .map(normalize_market)
                            .or_else(|| obj.get("market").and_then(|v| v.as_str()).map(normalize_market))
                            .unwrap_or_else(|| fallback_mkt.clone());
                        let sym = symbol_override
                            .map(|s| s.trim().to_ascii_uppercase())
                            .or_else(|| {
                                obj.get("symbol")
                                    .and_then(|v| v.as_str())
                                    .map(|s| s.trim().to_ascii_uppercase())
                            })
                            .filter(|s| !s.is_empty())
                            .unwrap_or_else(|| fallback_sym.clone());

                        let record_type = obj
                            .get("record_type")
                            .or_else(|| obj.get("event_type"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        let source_str = obj
                            .get("source")
                            .and_then(|v| v.as_str())
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .unwrap_or_else(|| "recorder".to_string());

                        // 1) Recorder L2 orderbook frame OR bq_research OrderBookSnapshotEvent
                        if (obj.get("bids").is_some() && obj.get("asks").is_some())
                            || record_type == "OrderBookSnapshotEvent"
                        {
                            let ts = match parse_i64_val(
                                obj.get("receive_time_utc_ns")
                                    .or_else(|| obj.get("ts_recv_ns"))
                                    .or_else(|| obj.get("ts_ns")),
                            ) {
                                Some(v) => v,
                                None => continue,
                            };
                            let exch_ts = parse_i64_val(
                                obj.get("event_time_utc_ns")
                                    .or_else(|| obj.get("ts_event_ns"))
                                    .or_else(|| obj.get("transaction_time_utc_ns")),
                            )
                            .unwrap_or(ts);
                            let bids = parse_levels(obj.get("bids"));
                            let asks = parse_levels(obj.get("asks"));
                            if bids.is_empty() || asks.is_empty() {
                                continue;
                            }
                            let best_bid = bids[0][0];
                            let best_ask = asks[0][0];
                            let mid = parse_f64_val(obj.get("mid_price").or_else(|| obj.get("mid")))
                                .unwrap_or(0.5 * (best_bid + best_ask));
                            let spread = parse_f64_val(obj.get("spread"))
                                .unwrap_or((best_ask - best_bid).max(0.0));
                            let imb5 = parse_f64_val(obj.get("top_5_depth_imbalance"))
                                .unwrap_or_else(|| compute_imbalance(&bids, &asks, 5));
                            let imb10 = parse_f64_val(obj.get("top_10_depth_imbalance"))
                                .unwrap_or_else(|| compute_imbalance(&bids, &asks, 10));
                            let update_id = parse_i64_val(
                                obj.get("update_id").or_else(|| obj.get("last_update_id")),
                            )
                            .unwrap_or(0);
                            let health =
                                health_from_state_str(obj.get("state").and_then(|v| v.as_str()));
                            let chunk_id = obj
                                .get("source_chunk_id")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            let bids_json = serde_json::to_string(&bids).unwrap_or_else(|_| "[]".to_string());
                            let asks_json = serde_json::to_string(&asks).unwrap_or_else(|_| "[]".to_string());

                            l2_stmt
                                .execute(params![
                                    mkt,
                                    sym,
                                    ts,
                                    exch_ts,
                                    update_id,
                                    best_bid,
                                    best_ask,
                                    mid,
                                    spread,
                                    imb5,
                                    imb10,
                                    bids_json,
                                    asks_json,
                                    health,
                                    source_str,
                                    chunk_id,
                                    src_file_str
                                ])
                                .map_err(|e| format!("insert l2 frame: {e}"))?;
                            l2_frames_inserted += 1;

                            // Also populate top-of-book quote_events track with real source
                            quote_stmt
                                .execute(params![
                                    mkt,
                                    sym,
                                    ts,
                                    exch_ts,
                                    best_bid,
                                    best_ask,
                                    mid,
                                    health,
                                    source_str,
                                    src_file_str
                                ])
                                .map_err(|e| format!("insert l2 top quote: {e}"))?;
                            quotes_inserted += 1;
                            continue;
                        }

                        // 2) Trade / AggTrade record
                        if record_type == "agg_trade"
                            || record_type == "AggTradeEvent"
                            || obj.get("agg_trade_id").is_some()
                        {
                            let ts = match parse_i64_val(
                                obj.get("receive_time_utc_ns")
                                    .or_else(|| obj.get("ts_recv_ns"))
                                    .or_else(|| obj.get("trade_time_utc_ns"))
                                    .or_else(|| obj.get("ts_event_ns")),
                            ) {
                                Some(v) => v,
                                None => continue,
                            };
                            let exch_ts = parse_i64_val(
                                obj.get("trade_time_utc_ns")
                                    .or_else(|| obj.get("ts_event_ns"))
                                    .or_else(|| obj.get("event_time_utc_ns")),
                            )
                            .unwrap_or(ts);
                            let price = match parse_f64_val(obj.get("price")) {
                                Some(v) => v,
                                None => continue,
                            };
                            let qty = match parse_f64_val(obj.get("quantity").or_else(|| obj.get("qty"))) {
                                Some(v) => v,
                                None => continue,
                            };
                            let agg_id = obj
                                .get("agg_trade_id")
                                .and_then(|v| {
                                    v.as_str()
                                        .map(|s| s.to_string())
                                        .or_else(|| v.as_i64().map(|i| i.to_string()))
                                        .or_else(|| v.as_u64().map(|u| u.to_string()))
                                })
                                .unwrap_or_else(|| format!("synthetic_key_{ts}_{line_idx}"));
                            let buyer_is_maker = if obj
                                .get("buyer_is_maker")
                                .or_else(|| obj.get("is_buyer_maker"))
                                .and_then(|v| v.as_bool())
                                .unwrap_or(false)
                            {
                                1i64
                            } else {
                                0i64
                            };
                            let health =
                                health_from_state_str(obj.get("state").and_then(|v| v.as_str()));

                            let changed = trade_stmt
                                .execute(params![
                                    mkt,
                                    sym,
                                    agg_id,
                                    ts,
                                    exch_ts,
                                    price,
                                    qty,
                                    buyer_is_maker,
                                    health,
                                    source_str,
                                    src_file_str
                                ])
                                .map_err(|e| format!("insert trade: {e}"))?;
                            if changed > 0 {
                                trades_inserted += 1;
                            } else {
                                trades_deduplicated += 1;
                            }
                            continue;
                        }

                        // 3) Quote / BookTickerEvent
                        if record_type == "BookTickerEvent"
                            || (obj.get("best_bid").is_some() && obj.get("best_ask").is_some())
                            || (obj.get("bid_price").is_some() && obj.get("ask_price").is_some())
                        {
                            let ts = match parse_i64_val(
                                obj.get("receive_time_utc_ns")
                                    .or_else(|| obj.get("ts_recv_ns"))
                                    .or_else(|| obj.get("ts_ns")),
                            ) {
                                Some(v) => v,
                                None => continue,
                            };
                            let exch_ts = parse_i64_val(
                                obj.get("event_time_utc_ns").or_else(|| obj.get("ts_event_ns")),
                            )
                            .unwrap_or(ts);
                            let bid = match parse_f64_val(
                                obj.get("best_bid").or_else(|| obj.get("bid_price")),
                            ) {
                                Some(v) => v,
                                None => continue,
                            };
                            let ask = match parse_f64_val(
                                obj.get("best_ask").or_else(|| obj.get("ask_price")),
                            ) {
                                Some(v) => v,
                                None => continue,
                            };
                            let mid = parse_f64_val(obj.get("mid_price").or_else(|| obj.get("mid")))
                                .unwrap_or(0.5 * (bid + ask));
                            let health =
                                health_from_state_str(obj.get("state").and_then(|v| v.as_str()));
                            quote_stmt
                                .execute(params![
                                    mkt,
                                    sym,
                                    ts,
                                    exch_ts,
                                    bid,
                                    ask,
                                    mid,
                                    health,
                                    source_str,
                                    src_file_str
                                ])
                                .map_err(|e| format!("insert bbo quote: {e}"))?;
                            quotes_inserted += 1;
                            continue;
                        }
                    }
                }
            }
            tx.commit().map_err(|e| format!("commit import tx: {e}"))?;

            rebuild_quote_rollups(&mut conn)?;

            let built_at = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
                .to_string();
            conn.execute(
                "INSERT OR REPLACE INTO index_meta (key, value) VALUES ('built_at_ns', ?1)",
                params![built_at],
            )
            .map_err(|e| format!("save built_at_ns: {e}"))?;

            let mut markets: Vec<String> = Vec::new();
            {
                let mut ms = conn
                    .prepare(
                        "SELECT DISTINCT market FROM (
                            SELECT market FROM quote_events
                            UNION SELECT market FROM trade_events
                            UNION SELECT market FROM orderbook_frames
                         ) ORDER BY market ASC",
                    )
                    .map_err(|e| format!("list markets: {e}"))?;
                for m in ms.query_map([], |r| r.get::<_, String>(0)).map_err(|e| e.to_string())?.flatten() {
                    markets.push(m);
                }
            }
            let mut symbols: Vec<String> = Vec::new();
            {
                let mut ss = conn
                    .prepare(
                        "SELECT DISTINCT symbol FROM (
                            SELECT symbol FROM quote_events
                            UNION SELECT symbol FROM trade_events
                            UNION SELECT symbol FROM orderbook_frames
                         ) ORDER BY symbol ASC",
                    )
                    .map_err(|e| format!("list symbols: {e}"))?;
                for s in ss.query_map([], |r| r.get::<_, String>(0)).map_err(|e| e.to_string())?.flatten() {
                    symbols.push(s);
                }
            }

            // Flush WAL and switch staging DB to single-file DELETE mode before atomic rename
            conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode = DELETE;")
                .map_err(|e| format!("checkpoint staging: {e}"))?;
            drop(conn);
            let _ = fs::remove_file(format!("{}-wal", staging_path.to_string_lossy()));
            let _ = fs::remove_file(format!("{}-shm", staging_path.to_string_lossy()));

            Ok((
                quotes_inserted,
                trades_inserted,
                trades_deduplicated,
                l2_frames_inserted,
                markets,
                symbols,
            ))
        })();

    match build_result {
        Ok((quotes_inserted, trades_inserted, trades_deduplicated, l2_frames_inserted, markets, symbols)) => {
            // Remove stale sidecars on target before swap
            let _ = fs::remove_file(format!("{}-wal", target_db_path.to_string_lossy()));
            let _ = fs::remove_file(format!("{}-shm", target_db_path.to_string_lossy()));
            // Atomic swap (Windows requires removing existing target first if rename fails)
            if let Err(_e) = fs::rename(&staging_path, target_db_path) {
                let _ = fs::remove_file(target_db_path);
                fs::rename(&staging_path, target_db_path)
                    .map_err(|e| format!("atomic swap index db: {e}"))?;
            }
            Ok(IndexImportSummary {
                status: "OK".to_string(),
                index_path: target_db_path.to_string_lossy().to_string(),
                schema_version: INDEX_SCHEMA_VERSION.to_string(),
                files_imported: files.iter().map(|p| p.to_string_lossy().to_string()).collect(),
                quotes_inserted,
                trades_inserted,
                trades_deduplicated,
                l2_frames_inserted,
                markets,
                symbols,
                elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
            })
        }
        Err(err) => {
            let _ = fs::remove_file(&staging_path);
            let _ = fs::remove_file(format!("{}-wal", staging_path.to_string_lossy()));
            let _ = fs::remove_file(format!("{}-shm", staging_path.to_string_lossy()));
            Err(err)
        }
    }
}

pub fn inspect_index_inventory(db_path: &Path) -> Result<IndexInventory, String> {
    match check_index_schema(db_path)? {
        SchemaCheck::Missing => Ok(IndexInventory {
            status: "EMPTY".to_string(),
            index_path: db_path.to_string_lossy().to_string(),
            schema_version: None,
            markets: vec![],
            symbols: vec![],
            quotes_count: 0,
            trades_count: 0,
            l2_frames_count: 0,
            min_ts_ns: None,
            max_ts_ns: None,
            warning: None,
        }),
        SchemaCheck::LegacyV1(msg) => Ok(IndexInventory {
            status: "LEGACY_REBUILD_REQUIRED".to_string(),
            index_path: db_path.to_string_lossy().to_string(),
            schema_version: Some("1".to_string()),
            markets: vec![],
            symbols: vec![],
            quotes_count: 0,
            trades_count: 0,
            l2_frames_count: 0,
            min_ts_ns: None,
            max_ts_ns: None,
            warning: Some(msg),
        }),
        SchemaCheck::ValidV2 => {
            let conn = Connection::open(db_path).map_err(|e| format!("open index: {e}"))?;
            let quotes_count: i64 = conn
                .query_row("SELECT COUNT(*) FROM quote_events", [], |r| r.get(0))
                .unwrap_or(0);
            let trades_count: i64 = conn
                .query_row("SELECT COUNT(*) FROM trade_events", [], |r| r.get(0))
                .unwrap_or(0);
            let l2_frames_count: i64 = conn
                .query_row("SELECT COUNT(*) FROM orderbook_frames", [], |r| r.get(0))
                .unwrap_or(0);

            let (min_ts, max_ts): (Option<i64>, Option<i64>) = conn
                .query_row(
                    "SELECT MIN(ts_ns), MAX(ts_ns) FROM (
                        SELECT ts_ns FROM quote_events
                        UNION ALL SELECT ts_ns FROM trade_events
                        UNION ALL SELECT ts_ns FROM orderbook_frames
                     )",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap_or((None, None));

            let mut markets = Vec::new();
            if let Ok(mut stmt) = conn.prepare(
                "SELECT DISTINCT market FROM (
                    SELECT market FROM quote_events
                    UNION SELECT market FROM trade_events
                    UNION SELECT market FROM orderbook_frames
                 ) ORDER BY market ASC",
            ) {
                if let Ok(iter) = stmt.query_map([], |r| r.get::<_, String>(0)) {
                    for m in iter.flatten() {
                        markets.push(m);
                    }
                }
            }
            let mut symbols = Vec::new();
            if let Ok(mut stmt) = conn.prepare(
                "SELECT DISTINCT symbol FROM (
                    SELECT symbol FROM quote_events
                    UNION SELECT symbol FROM trade_events
                    UNION SELECT symbol FROM orderbook_frames
                 ) ORDER BY symbol ASC",
            ) {
                if let Ok(iter) = stmt.query_map([], |r| r.get::<_, String>(0)) {
                    for s in iter.flatten() {
                        symbols.push(s);
                    }
                }
            }

            Ok(IndexInventory {
                status: if quotes_count + trades_count + l2_frames_count > 0 {
                    "OK".to_string()
                } else {
                    "EMPTY".to_string()
                },
                index_path: db_path.to_string_lossy().to_string(),
                schema_version: Some(INDEX_SCHEMA_VERSION.to_string()),
                markets,
                symbols,
                quotes_count: quotes_count as usize,
                trades_count: trades_count as usize,
                l2_frames_count: l2_frames_count as usize,
                min_ts_ns: min_ts.map(|v| v.to_string()),
                max_ts_ns: max_ts.map(|v| v.to_string()),
                warning: None,
            })
        }
    }
}

/// Computes effective half-open upper bound `eff_end_ns` combining optional `end_ns` (exclusive)
/// and optional `visible_cutoff_ns` (inclusive: `ts <= visible_cutoff_ns` <=> `ts < visible_cutoff_ns + 1`).
fn effective_upper_exclusive(end_ns: Option<i64>, visible_cutoff_ns: Option<i64>) -> Option<i64> {
    let cutoff_excl = visible_cutoff_ns.map(|c| c.saturating_add(1));
    match (end_ns, cutoff_excl) {
        (Some(e), Some(c)) => Some(e.min(c)),
        (Some(e), None) => Some(e),
        (None, Some(c)) => Some(c),
        (None, None) => None,
    }
}

#[derive(Clone)]
struct ScreenBucketAcc {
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
    count: usize,
    source: String,
}

impl ScreenBucketAcc {
    fn from_point(ts: i64, bid: f64, ask: f64, mid: f64, health: i64, source: String) -> Self {
        Self {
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
            count: 1,
            source,
        }
    }

    fn merge_point(&mut self, ts: i64, bid: f64, ask: f64, mid: f64, health: i64, source: &str) {
        if ts < self.first_ts {
            self.first_ts = ts;
            self.first_mid = mid;
        }
        if ts >= self.last_ts {
            self.last_ts = ts;
            self.last_mid = mid;
        }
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
        self.count += 1;
        if self.source.is_empty() && !source.is_empty() {
            self.source = source.to_string();
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn merge_rollup(
        &mut self,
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
        row_count: usize,
        source: &str,
    ) {
        if first_ts < self.first_ts {
            self.first_ts = first_ts;
            self.first_mid = first_mid;
        }
        if last_ts >= self.last_ts {
            self.last_ts = last_ts;
            self.last_mid = last_mid;
        }
        if low_mid < self.low_mid {
            self.low_mid = low_mid;
        }
        if high_mid > self.high_mid {
            self.high_mid = high_mid;
        }
        self.sum_bid += sum_bid;
        self.sum_ask += sum_ask;
        self.sum_mid += sum_mid;
        if min_health < self.min_health {
            self.min_health = min_health;
        }
        self.count += row_count;
        if self.source.is_empty() && !source.is_empty() {
            self.source = source.to_string();
        }
    }
}

/// Queries the `quote_mid` track over exact half-open `[start_ns, end_ns)` with optional `visible_cutoff_ns`
/// (inclusive prefix `ts <= visible_cutoff_ns`) and `clock_mode`.
///
/// Uses 100ms rollups ONLY for buckets strictly contained inside `[query_lo, query_hi)` and falls back
/// to raw `quote_events` for the left/right partial fragments so results match a full raw scan exactly.
pub fn query_chart_window(
    db_path: &Path,
    market: &str,
    symbol: &str,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    max_buckets: usize,
    clock_mode: ClockMode,
    visible_cutoff_ns: Option<i64>,
) -> Result<ChartWindowResponse, String> {
    let t0 = Instant::now();
    let norm_mkt = normalize_market(market);
    let norm_sym = symbol.trim().to_ascii_uppercase();

    match check_index_schema(db_path)? {
        SchemaCheck::Missing => {
            return Ok(ChartWindowResponse {
                status: "EMPTY".to_string(),
                track_kind: "quote_mid".to_string(),
                clock_mode: clock_mode.as_str().to_string(),
                market: norm_mkt,
                symbol: norm_sym,
                t0_ns: "0".to_string(),
                t1_ns: "0".to_string(),
                visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
                total_rows_in_window: 0,
                returned_buckets: 0,
                query_ms: t0.elapsed().as_secs_f64() * 1000.0,
                used_rollup: false,
                warning: None,
                points: vec![],
                gap_segments: vec![],
            });
        }
        SchemaCheck::LegacyV1(msg) => {
            return Ok(ChartWindowResponse {
                status: "LEGACY_REBUILD_REQUIRED".to_string(),
                track_kind: "quote_mid".to_string(),
                clock_mode: clock_mode.as_str().to_string(),
                market: norm_mkt,
                symbol: norm_sym,
                t0_ns: "0".to_string(),
                t1_ns: "0".to_string(),
                visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
                total_rows_in_window: 0,
                returned_buckets: 0,
                query_ms: t0.elapsed().as_secs_f64() * 1000.0,
                used_rollup: false,
                warning: Some(msg),
                points: vec![],
                gap_segments: vec![],
            });
        }
        SchemaCheck::ValidV2 => {}
    }

    let conn = Connection::open(db_path).map_err(|e| format!("open sqlite index: {e}"))?;
    let ts_col = clock_mode.ts_column();
    let eff_end = effective_upper_exclusive(end_ns, visible_cutoff_ns);

    if let (Some(s), Some(e)) = (start_ns, eff_end) {
        if e <= s {
            return Ok(ChartWindowResponse {
                status: "EMPTY".to_string(),
                track_kind: "quote_mid".to_string(),
                clock_mode: clock_mode.as_str().to_string(),
                market: norm_mkt,
                symbol: norm_sym,
                t0_ns: s.to_string(),
                t1_ns: e.to_string(),
                visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
                total_rows_in_window: 0,
                returned_buckets: 0,
                query_ms: t0.elapsed().as_secs_f64() * 1000.0,
                used_rollup: false,
                warning: None,
                points: vec![],
                gap_segments: vec![],
            });
        }
    }

    // Half-open [start_ns, eff_end)
    let bounds_sql = format!(
        "SELECT MIN({ts_col}), MAX({ts_col}), COUNT(*) FROM quote_events
         WHERE market = ?1 AND symbol = ?2
           AND (?3 IS NULL OR {ts_col} >= ?3)
           AND (?4 IS NULL OR {ts_col} < ?4)"
    );
    let (min_ts, max_ts, total_rows): (Option<i64>, Option<i64>, i64) = conn
        .query_row(&bounds_sql, params![norm_mkt, norm_sym, start_ns, eff_end], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .map_err(|e| format!("bounds query: {e}"))?;

    let (Some(lo_data), Some(hi_data)) = (min_ts, max_ts) else {
        return Ok(ChartWindowResponse {
            status: "EMPTY".to_string(),
            track_kind: "quote_mid".to_string(),
            clock_mode: clock_mode.as_str().to_string(),
            market: norm_mkt,
            symbol: norm_sym,
            t0_ns: "0".to_string(),
            t1_ns: "0".to_string(),
            visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
            total_rows_in_window: 0,
            returned_buckets: 0,
            query_ms: t0.elapsed().as_secs_f64() * 1000.0,
            used_rollup: false,
            warning: None,
            points: vec![],
            gap_segments: vec![],
        });
    };

    // Exact query interval [q_lo, q_hi)
    let q_lo = start_ns.unwrap_or(lo_data);
    let q_hi = eff_end.unwrap_or_else(|| hi_data.saturating_add(1));

    let buckets = max_buckets.clamp(32, 2400) as i64;
    let span = (hi_data - lo_data).max(1);
    let bucket_ns = (span / buckets).max(1);

    let mut acc_map: BTreeMap<i64, ScreenBucketAcc> = BTreeMap::new();
    let mut used_rollup = false;

    let feed_raw_range = |acc_map: &mut BTreeMap<i64, ScreenBucketAcc>,
                          r_lo: i64,
                          r_hi: i64|
     -> Result<(), String> {
        if r_hi <= r_lo {
            return Ok(());
        }
        let raw_sql = format!(
            "SELECT {ts_col}, bid, ask, mid, health, source FROM quote_events
             WHERE market = ?1 AND symbol = ?2 AND {ts_col} >= ?3 AND {ts_col} < ?4
             ORDER BY {ts_col} ASC, rowid ASC"
        );
        let mut stmt = conn
            .prepare(&raw_sql)
            .map_err(|e| format!("prep raw quote query: {e}"))?;
        let rows = stmt
            .query_map(params![norm_mkt, norm_sym, r_lo, r_hi], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, f64>(1)?,
                    r.get::<_, f64>(2)?,
                    r.get::<_, f64>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, String>(5)?,
                ))
            })
            .map_err(|e| format!("run raw quote query: {e}"))?;
        for row in rows {
            let (ts, bid, ask, mid, health, src) = row.map_err(|e| format!("read quote: {e}"))?;
            let bkt = ((ts - lo_data) / bucket_ns).max(0);
            match acc_map.get_mut(&bkt) {
                Some(acc) => acc.merge_point(ts, bid, ask, mid, health, &src),
                None => {
                    acc_map.insert(bkt, ScreenBucketAcc::from_point(ts, bid, ask, mid, health, src));
                }
            }
        }
        Ok(())
    };

    if total_rows > ROLLUP_THRESHOLD_ROWS && bucket_ns >= ROLLUP_BUCKET_NS {
        let full_lo = {
            let rem = q_lo.rem_euclid(ROLLUP_BUCKET_NS);
            if rem == 0 {
                q_lo
            } else {
                q_lo.saturating_add(ROLLUP_BUCKET_NS - rem)
            }
        };
        let full_hi = q_hi.div_euclid(ROLLUP_BUCKET_NS) * ROLLUP_BUCKET_NS;

        if full_lo < full_hi {
            used_rollup = true;
            // 1. Left partial edge fragment [q_lo, full_lo) from raw table
            feed_raw_range(&mut acc_map, q_lo, full_lo)?;

            // 2. Strictly contained interior 100ms buckets [full_lo, full_hi)
            let mut crossing_buckets: Vec<i64> = Vec::new();
            {
                let mut rstmt = conn
                    .prepare(
                        "SELECT bucket_ns, first_ts, last_ts, first_mid, last_mid, low_mid, high_mid,
                                sum_bid, sum_ask, sum_mid, min_health, row_count, sample_source
                         FROM quote_rollup_100ms
                         WHERE market = ?1 AND symbol = ?2 AND clock_mode = ?3
                           AND bucket_ns >= ?4 AND bucket_ns < ?5
                         ORDER BY bucket_ns ASC",
                    )
                    .map_err(|e| format!("prep rollup interior query: {e}"))?;
                let rows = rstmt
                    .query_map(
                        params![norm_mkt, norm_sym, clock_mode.as_str(), full_lo, full_hi],
                        |r| {
                            Ok((
                                r.get::<_, i64>(0)?,
                                r.get::<_, i64>(1)?,
                                r.get::<_, i64>(2)?,
                                r.get::<_, f64>(3)?,
                                r.get::<_, f64>(4)?,
                                r.get::<_, f64>(5)?,
                                r.get::<_, f64>(6)?,
                                r.get::<_, f64>(7)?,
                                r.get::<_, f64>(8)?,
                                r.get::<_, f64>(9)?,
                                r.get::<_, i64>(10)?,
                                r.get::<_, i64>(11)?,
                                r.get::<_, String>(12)?,
                            ))
                        },
                    )
                    .map_err(|e| format!("run rollup interior query: {e}"))?;

                for row in rows {
                    let (
                        bkt_ns,
                        first_ts,
                        last_ts,
                        first_mid,
                        last_mid,
                        low_mid,
                        high_mid,
                        sum_bid,
                        sum_ask,
                        sum_mid,
                        min_health,
                        row_count,
                        src,
                    ) = row.map_err(|e| format!("read rollup: {e}"))?;
                    let sb_first = ((first_ts - lo_data) / bucket_ns).max(0);
                    let sb_last = ((last_ts - lo_data) / bucket_ns).max(0);
                    if sb_first != sb_last {
                        crossing_buckets.push(bkt_ns);
                        continue;
                    }
                    let rc = row_count.max(1) as usize;
                    match acc_map.get_mut(&sb_first) {
                        Some(acc) => acc.merge_rollup(
                            first_ts,
                            last_ts,
                            first_mid,
                            last_mid,
                            low_mid,
                            high_mid,
                            sum_bid,
                            sum_ask,
                            sum_mid,
                            min_health,
                            rc,
                            &src,
                        ),
                        None => {
                            acc_map.insert(
                                sb_first,
                                ScreenBucketAcc {
                                    first_ts,
                                    last_ts,
                                    first_mid,
                                    last_mid,
                                    low_mid,
                                    high_mid,
                                    sum_bid,
                                    sum_ask,
                                    sum_mid,
                                    min_health,
                                    count: rc,
                                    source: src,
                                },
                            );
                        }
                    }
                }
            }
            for cb in crossing_buckets {
                feed_raw_range(&mut acc_map, cb, cb.saturating_add(ROLLUP_BUCKET_NS))?;
            }

            // 3. Right partial edge fragment [full_hi, q_hi) from raw table
            feed_raw_range(&mut acc_map, full_hi, q_hi)?;
        } else {
            feed_raw_range(&mut acc_map, q_lo, q_hi)?;
        }
    } else {
        feed_raw_range(&mut acc_map, q_lo, q_hi)?;
    }

    let mut points = Vec::with_capacity(acc_map.len());
    let mut gaps = Vec::new();
    let mut in_gap: Option<String> = None;
    let mut last_ts_str = lo_data.to_string();

    for (_bkt_idx, acc) in acc_map {
        let cnt_f = (acc.count.max(1)) as f64;
        let pt = ReplayBarPoint {
            ts_ns: acc.first_ts.to_string(),
            last_ts_ns: acc.last_ts.to_string(),
            ts_rel_s: ((acc.first_ts - lo_data) as f64) / 1e9,
            open: acc.first_mid,
            high: acc.high_mid,
            low: acc.low_mid,
            close: acc.last_mid,
            avg_mid: acc.sum_mid / cnt_f,
            bid: acc.sum_bid / cnt_f,
            ask: acc.sum_ask / cnt_f,
            volume: 0.0, // quote track strictly carries zero trade volume
            sample_count: acc.count,
            health: acc.min_health,
            source: acc.source,
        };
        last_ts_str = pt.last_ts_ns.clone();
        if pt.health == 0 && in_gap.is_none() {
            in_gap = Some(pt.ts_ns.clone());
        } else if pt.health == 1 {
            if let Some(start_g) = in_gap.take() {
                gaps.push((start_g, pt.ts_ns.clone()));
            }
        }
        points.push(pt);
    }
    if let Some(start_g) = in_gap {
        gaps.push((start_g, last_ts_str));
    }

    Ok(ChartWindowResponse {
        status: "OK".to_string(),
        track_kind: "quote_mid".to_string(),
        clock_mode: clock_mode.as_str().to_string(),
        market: norm_mkt,
        symbol: norm_sym,
        t0_ns: lo_data.to_string(),
        t1_ns: hi_data.to_string(),
        visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
        total_rows_in_window: total_rows as usize,
        returned_buckets: points.len(),
        query_ms: t0.elapsed().as_secs_f64() * 1000.0,
        used_rollup,
        warning: None,
        points,
        gap_segments: gaps,
    })
}

/// Aggregates real `trade_events` (deduplicated by `agg_trade_id`) into standard OHLCV K-line candles.
pub fn query_trade_klines(
    db_path: &Path,
    market: &str,
    symbol: &str,
    interval_ns: i64,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    clock_mode: ClockMode,
    visible_cutoff_ns: Option<i64>,
) -> Result<TradeKlinesResponse, String> {
    let t0 = Instant::now();
    let norm_mkt = normalize_market(market);
    let norm_sym = symbol.trim().to_ascii_uppercase();
    let bar_ns = interval_ns.max(1_000_000_000); // at least 1s

    match check_index_schema(db_path)? {
        SchemaCheck::Missing => {
            return Ok(TradeKlinesResponse {
                status: "EMPTY".to_string(),
                track_kind: "trade_klines".to_string(),
                clock_mode: clock_mode.as_str().to_string(),
                market: norm_mkt,
                symbol: norm_sym,
                interval_ns: bar_ns.to_string(),
                t0_ns: "0".to_string(),
                t1_ns: "0".to_string(),
                visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
                total_trades_in_window: 0,
                total_volume: 0.0,
                returned_bars: 0,
                query_ms: t0.elapsed().as_secs_f64() * 1000.0,
                warning: None,
                bars: vec![],
            });
        }
        SchemaCheck::LegacyV1(msg) => {
            return Ok(TradeKlinesResponse {
                status: "LEGACY_REBUILD_REQUIRED".to_string(),
                track_kind: "trade_klines".to_string(),
                clock_mode: clock_mode.as_str().to_string(),
                market: norm_mkt,
                symbol: norm_sym,
                interval_ns: bar_ns.to_string(),
                t0_ns: "0".to_string(),
                t1_ns: "0".to_string(),
                visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
                total_trades_in_window: 0,
                total_volume: 0.0,
                returned_bars: 0,
                query_ms: t0.elapsed().as_secs_f64() * 1000.0,
                warning: Some(msg),
                bars: vec![],
            });
        }
        SchemaCheck::ValidV2 => {}
    }

    let conn = Connection::open(db_path).map_err(|e| format!("open sqlite index: {e}"))?;
    let ts_col = clock_mode.ts_column();
    let eff_end = effective_upper_exclusive(end_ns, visible_cutoff_ns);

    let sql = format!(
        "SELECT {ts_col}, agg_trade_id, price, qty, buyer_is_maker, health, source
         FROM trade_events
         WHERE market = ?1 AND symbol = ?2
           AND (?3 IS NULL OR {ts_col} >= ?3)
           AND (?4 IS NULL OR {ts_col} < ?4)
         ORDER BY {ts_col} ASC, CAST(agg_trade_id AS INTEGER) ASC, agg_trade_id ASC"
    );
    let mut stmt = conn.prepare(&sql).map_err(|e| format!("prep trade klines: {e}"))?;
    let rows = stmt
        .query_map(params![norm_mkt, norm_sym, start_ns, eff_end], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, f64>(2)?,
                r.get::<_, f64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, String>(6)?,
            ))
        })
        .map_err(|e| format!("run trade klines: {e}"))?;

    struct BarAcc {
        open_ts: i64,
        open: f64,
        high: f64,
        low: f64,
        close: f64,
        volume: f64,
        buy_volume: f64,
        sell_volume: f64,
        count: usize,
        min_health: i64,
        source: String,
    }

    let mut map: BTreeMap<i64, BarAcc> = BTreeMap::new();
    let mut total_trades = 0usize;
    let mut total_volume = 0.0f64;
    let mut min_ts: Option<i64> = None;
    let mut max_ts: Option<i64> = None;

    for row in rows {
        let (ts, price, qty, buyer_is_maker, health, src) =
            row.map_err(|e| format!("read trade row: {e}"))?;
        total_trades += 1;
        total_volume += qty;
        if min_ts.map(|m| ts < m).unwrap_or(true) {
            min_ts = Some(ts);
        }
        if max_ts.map(|m| ts > m).unwrap_or(true) {
            max_ts = Some(ts);
        }
        let bkt = ts.div_euclid(bar_ns) * bar_ns;
        let (bv, sv) = if buyer_is_maker == 0 {
            (qty, 0.0)
        } else {
            (0.0, qty)
        };
        match map.get_mut(&bkt) {
            Some(acc) => {
                if price > acc.high {
                    acc.high = price;
                }
                if price < acc.low {
                    acc.low = price;
                }
                acc.close = price;
                acc.volume += qty;
                acc.buy_volume += bv;
                acc.sell_volume += sv;
                acc.count += 1;
                if health < acc.min_health {
                    acc.min_health = health;
                }
            }
            None => {
                map.insert(
                    bkt,
                    BarAcc {
                        open_ts: bkt,
                        open: price,
                        high: price,
                        low: price,
                        close: price,
                        volume: qty,
                        buy_volume: bv,
                        sell_volume: sv,
                        count: 1,
                        min_health: health,
                        source: src,
                    },
                );
            }
        }
    }

    let mut bars = Vec::with_capacity(map.len());
    for (_k, acc) in map {
        let close_ts = acc.open_ts.saturating_add(bar_ns);
        let is_forming = visible_cutoff_ns
            .map(|cut| close_ts > cut.saturating_add(1))
            .unwrap_or(false);
        bars.push(TradeKlineBar {
            open_ts_ns: acc.open_ts.to_string(),
            close_ts_ns: close_ts.to_string(),
            open: acc.open,
            high: acc.high,
            low: acc.low,
            close: acc.close,
            volume: acc.volume,
            buy_volume: acc.buy_volume,
            sell_volume: acc.sell_volume,
            trade_count: acc.count,
            is_forming,
            health: acc.min_health,
            source: acc.source,
        });
    }

    Ok(TradeKlinesResponse {
        status: if bars.is_empty() {
            "EMPTY".to_string()
        } else {
            "OK".to_string()
        },
        track_kind: "trade_klines".to_string(),
        clock_mode: clock_mode.as_str().to_string(),
        market: norm_mkt,
        symbol: norm_sym,
        interval_ns: bar_ns.to_string(),
        t0_ns: min_ts.unwrap_or(0).to_string(),
        t1_ns: max_ts.unwrap_or(0).to_string(),
        visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
        total_trades_in_window: total_trades,
        total_volume,
        returned_bars: bars.len(),
        query_ms: t0.elapsed().as_secs_f64() * 1000.0,
        warning: None,
        bars,
    })
}

/// Queries real L2 orderbook frames over `[start_ns, end_ns)` with `visible_cutoff_ns` prefix guard.
pub fn query_l2_frames(
    db_path: &Path,
    market: &str,
    symbol: &str,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    clock_mode: ClockMode,
    visible_cutoff_ns: Option<i64>,
    limit: usize,
) -> Result<L2FramesResponse, String> {
    let t0 = Instant::now();
    let norm_mkt = normalize_market(market);
    let norm_sym = symbol.trim().to_ascii_uppercase();
    let max_rows = limit.clamp(1, 20_000) as i64;

    match check_index_schema(db_path)? {
        SchemaCheck::Missing => {
            return Ok(L2FramesResponse {
                status: "EMPTY".to_string(),
                clock_mode: clock_mode.as_str().to_string(),
                market: norm_mkt,
                symbol: norm_sym,
                t0_ns: "0".to_string(),
                t1_ns: "0".to_string(),
                visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
                total_frames_in_window: 0,
                returned_frames: 0,
                query_ms: t0.elapsed().as_secs_f64() * 1000.0,
                warning: None,
                frames: vec![],
            });
        }
        SchemaCheck::LegacyV1(msg) => {
            return Ok(L2FramesResponse {
                status: "LEGACY_REBUILD_REQUIRED".to_string(),
                clock_mode: clock_mode.as_str().to_string(),
                market: norm_mkt,
                symbol: norm_sym,
                t0_ns: "0".to_string(),
                t1_ns: "0".to_string(),
                visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
                total_frames_in_window: 0,
                returned_frames: 0,
                query_ms: t0.elapsed().as_secs_f64() * 1000.0,
                warning: Some(msg),
                frames: vec![],
            });
        }
        SchemaCheck::ValidV2 => {}
    }

    let conn = Connection::open(db_path).map_err(|e| format!("open sqlite index: {e}"))?;
    let ts_col = clock_mode.ts_column();
    let eff_end = effective_upper_exclusive(end_ns, visible_cutoff_ns);

    let count_sql = format!(
        "SELECT MIN({ts_col}), MAX({ts_col}), COUNT(*) FROM orderbook_frames
         WHERE market = ?1 AND symbol = ?2
           AND (?3 IS NULL OR {ts_col} >= ?3)
           AND (?4 IS NULL OR {ts_col} < ?4)"
    );
    let (min_ts, max_ts, total_frames): (Option<i64>, Option<i64>, i64) = conn
        .query_row(&count_sql, params![norm_mkt, norm_sym, start_ns, eff_end], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .map_err(|e| format!("count l2 frames: {e}"))?;

    let sql = format!(
        "SELECT ts_ns, exch_ts_ns, update_id, best_bid, best_ask, mid, spread, imb5, imb10,
                bids_json, asks_json, health, source, source_chunk_id
         FROM orderbook_frames
         WHERE market = ?1 AND symbol = ?2
           AND (?3 IS NULL OR {ts_col} >= ?3)
           AND (?4 IS NULL OR {ts_col} < ?4)
         ORDER BY {ts_col} ASC, update_id ASC
         LIMIT ?5"
    );
    let mut stmt = conn.prepare(&sql).map_err(|e| format!("prep l2 frames: {e}"))?;
    let rows = stmt
        .query_map(params![norm_mkt, norm_sym, start_ns, eff_end, max_rows], |r| {
            let bids_str: String = r.get(9)?;
            let asks_str: String = r.get(10)?;
            let bids: Vec<[f64; 2]> = serde_json::from_str(&bids_str).unwrap_or_default();
            let asks: Vec<[f64; 2]> = serde_json::from_str(&asks_str).unwrap_or_default();
            Ok(L2FrameRecord {
                ts_ns: r.get::<_, i64>(0)?.to_string(),
                exch_ts_ns: r.get::<_, i64>(1)?.to_string(),
                update_id: r.get::<_, i64>(2)?.to_string(),
                best_bid: r.get(3)?,
                best_ask: r.get(4)?,
                mid: r.get(5)?,
                spread: r.get(6)?,
                imb5: r.get(7)?,
                imb10: r.get(8)?,
                bids,
                asks,
                health: r.get(11)?,
                source: r.get(12)?,
                source_chunk_id: r.get(13)?,
            })
        })
        .map_err(|e| format!("run l2 frames: {e}"))?;

    let mut frames = Vec::new();
    for item in rows {
        frames.push(item.map_err(|e| format!("read l2 frame: {e}"))?);
    }

    Ok(L2FramesResponse {
        status: if frames.is_empty() {
            "EMPTY".to_string()
        } else {
            "OK".to_string()
        },
        clock_mode: clock_mode.as_str().to_string(),
        market: norm_mkt,
        symbol: norm_sym,
        t0_ns: min_ts.unwrap_or(0).to_string(),
        t1_ns: max_ts.unwrap_or(0).to_string(),
        visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
        total_frames_in_window: total_frames as usize,
        returned_frames: frames.len(),
        query_ms: t0.elapsed().as_secs_f64() * 1000.0,
        warning: None,
        frames,
    })
}

/// Queries recent trades strictly up to `visible_cutoff_ns` (inclusive) for the replay trade tape.
pub fn query_recent_trades(
    db_path: &Path,
    market: &str,
    symbol: &str,
    clock_mode: ClockMode,
    visible_cutoff_ns: Option<i64>,
    limit: usize,
) -> Result<RecentTradesResponse, String> {
    let norm_mkt = normalize_market(market);
    let norm_sym = symbol.trim().to_ascii_uppercase();
    if !matches!(check_index_schema(db_path)?, SchemaCheck::ValidV2) {
        return Ok(RecentTradesResponse {
            status: "EMPTY".to_string(),
            clock_mode: clock_mode.as_str().to_string(),
            market: norm_mkt,
            symbol: norm_sym,
            visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
            trades: vec![],
        });
    }
    let conn = Connection::open(db_path).map_err(|e| format!("open sqlite index: {e}"))?;
    let ts_col = clock_mode.ts_column();
    let max_rows = limit.clamp(1, 500) as i64;
    let sql = format!(
        "SELECT agg_trade_id, ts_ns, exch_ts_ns, price, qty, buyer_is_maker, source
         FROM trade_events
         WHERE market = ?1 AND symbol = ?2
           AND (?3 IS NULL OR {ts_col} <= ?3)
         ORDER BY {ts_col} DESC, CAST(agg_trade_id AS INTEGER) DESC
         LIMIT ?4"
    );
    let mut stmt = conn.prepare(&sql).map_err(|e| format!("prep recent trades: {e}"))?;
    let rows = stmt
        .query_map(params![norm_mkt, norm_sym, visible_cutoff_ns, max_rows], |r| {
            Ok(RecentTradeRecord {
                agg_trade_id: r.get(0)?,
                ts_ns: r.get::<_, i64>(1)?.to_string(),
                exch_ts_ns: r.get::<_, i64>(2)?.to_string(),
                price: r.get(3)?,
                qty: r.get(4)?,
                buyer_is_maker: r.get::<_, i64>(5)? != 0,
                source: r.get(6)?,
            })
        })
        .map_err(|e| format!("run recent trades: {e}"))?;
    let mut trades = Vec::new();
    for item in rows {
        trades.push(item.map_err(|e| format!("read trade: {e}"))?);
    }
    Ok(RecentTradesResponse {
        status: if trades.is_empty() {
            "EMPTY".to_string()
        } else {
            "OK".to_string()
        },
        clock_mode: clock_mode.as_str().to_string(),
        market: norm_mkt,
        symbol: norm_sym,
        visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
        trades,
    })
}
