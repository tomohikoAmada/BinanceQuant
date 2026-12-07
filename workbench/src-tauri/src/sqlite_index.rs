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
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tokio_util::sync::CancellationToken;

static INDEX_WRITE_LOCKS: OnceLock<Mutex<HashMap<PathBuf, Arc<Mutex<()>>>>> = OnceLock::new();

fn acquire_index_write_lock(db_path: &Path) -> Arc<Mutex<()>> {
    let canonical = db_path
        .parent()
        .and_then(|p| fs::canonicalize(p).ok())
        .map(|p| p.join(db_path.file_name().unwrap_or_default()))
        .unwrap_or_else(|| db_path.to_path_buf());
    let map_mutex = INDEX_WRITE_LOCKS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map_mutex.lock().unwrap_or_else(|e| e.into_inner());
    guard
        .entry(canonical)
        .or_insert_with(|| Arc::new(Mutex::new(())))
        .clone()
}

pub const INDEX_SCHEMA_VERSION: &str = "4";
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
    pub buy_notional: f64,
    pub sell_notional: f64,
    pub vwap: f64,
    pub trade_count: usize,
    pub is_forming: bool,
    pub late_revision: bool,
    pub bar_status: String,
    pub health: i64,
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiquidationRecord {
    pub market: String,
    pub symbol: String,
    pub ts_ns: String,
    pub exch_ts_ns: String,
    pub side: String,
    pub price: f64,
    pub avg_price: f64,
    pub orig_qty: f64,
    pub filled_qty: f64,
    pub notional_usdt: f64,
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiquidationsResponse {
    pub status: String,
    pub clock_mode: String,
    pub market: String,
    pub symbol: Option<String>,
    pub visible_cutoff_ns: Option<String>,
    pub total_observed: usize,
    pub total_notional_usdt: f64,
    pub symbols_observed: Vec<String>,
    pub records: Vec<LiquidationRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BigTradeRecord {
    pub agg_trade_id: String,
    pub ts_ns: String,
    pub exch_ts_ns: String,
    pub price: f64,
    pub qty: f64,
    pub notional_usdt: f64,
    pub buyer_is_maker: bool,
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeAnalyticsResponse {
    pub status: String,
    pub clock_mode: String,
    pub market: String,
    pub symbol: String,
    pub visible_cutoff_ns: Option<String>,
    pub total_trades: usize,
    pub total_volume: f64,
    pub total_buy_notional: f64,
    pub total_sell_notional: f64,
    pub net_taker_notional: f64,
    pub large_100k_count: usize,
    pub large_500k_count: usize,
    pub large_1m_count: usize,
    pub big_trades: Vec<BigTradeRecord>,
    pub top_trades: Vec<BigTradeRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct L2AsOfResponse {
    pub status: String,
    pub clock_mode: String,
    pub market: String,
    pub symbol: String,
    pub cursor_ts_ns: String,
    pub max_age_ns: String,
    pub age_ns: Option<String>,
    pub stale: bool,
    pub frame: Option<L2FrameRecord>,
    pub available_window_min_ns: Option<String>,
    pub available_window_max_ns: Option<String>,
    pub total_frames_for_symbol: usize,
    pub missing_exchange_ts_count: usize,
    pub message: Option<String>,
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
    pub exch_ts_ns: Option<String>,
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
    pub missing_exchange_ts_count: usize,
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
    pub quotes_deduplicated: usize,
    pub trades_inserted: usize,
    pub trades_deduplicated: usize,
    pub l2_frames_inserted: usize,
    pub l2_frames_deduplicated: usize,
    pub liquidations_inserted: usize,
    pub rows_read: usize,
    pub rows_accepted: usize,
    pub rows_rejected: usize,
    pub conflicts_detected: usize,
    pub first_error_line: Option<usize>,
    pub first_error_detail: Option<String>,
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
        "um_perpetual" | "usd_m_perpetual" | "usdm" | "usd_m" | "usd-m" | "futures_usdm" | "um" | "futures" => {
            "USD_M".to_string()
        }
        "cm_perpetual" | "coin_m_perpetual" | "coinm" | "coin_m" | "coin-m" | "futures_coinm" | "cm" => {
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
            exch_ts_ns INTEGER,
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
            exch_ts_ns INTEGER,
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
        CREATE TABLE IF NOT EXISTS liquidation_events (
            market TEXT NOT NULL,
            symbol TEXT NOT NULL,
            ts_ns INTEGER NOT NULL,
            exch_ts_ns INTEGER NOT NULL,
            side TEXT NOT NULL,
            price REAL NOT NULL,
            avg_price REAL NOT NULL,
            orig_qty REAL NOT NULL,
            filled_qty REAL NOT NULL,
            notional_usdt REAL NOT NULL,
            source TEXT NOT NULL,
            source_file TEXT NOT NULL,
            UNIQUE (market, symbol, ts_ns, side, price, orig_qty)
        );
        CREATE TABLE IF NOT EXISTS ingest_conflicts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source_file TEXT NOT NULL,
            stream TEXT NOT NULL,
            event_key TEXT NOT NULL,
            reason TEXT NOT NULL,
            existing_payload TEXT NOT NULL,
            incoming_payload TEXT NOT NULL
        );
        CREATE UNIQUE INDEX IF NOT EXISTS uq_quote_idempotent
            ON quote_events (market, symbol, ts_ns, bid, ask);
        CREATE UNIQUE INDEX IF NOT EXISTS uq_l2_idempotent
            ON orderbook_frames (market, symbol, ts_ns, update_id);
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
        CREATE INDEX IF NOT EXISTS idx_liq_mkt_sym_ts
            ON liquidation_events (market, symbol, ts_ns);
        CREATE INDEX IF NOT EXISTS idx_liq_mkt_ts
            ON liquidation_events (market, ts_ns);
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
            "旧索引需从原档重建：检测到不兼容索引版本 {:?}（旧版可能含未桥接增量衍生盘口，请使用 v4 重建）。",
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
                        r.get::<_, Option<i64>>(2)?,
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
                let (mkt, sym, ts_opt, bid, ask, mid, health, src) =
                    item.map_err(|e| format!("read quote row: {e}"))?;
                let Some(ts) = ts_opt else {
                    continue;
                };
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
/// (or frozen `bq_research` `events.jsonl`) using a single-writer lock, staging DB, idempotent
/// deduplication, conflict logging, and safe non-wiping atomic swap.
pub fn import_real_files_atomic(
    target_db_path: &Path,
    files: &[PathBuf],
    market_override: Option<&str>,
    symbol_override: Option<&str>,
    append_existing: bool,
) -> Result<IndexImportSummary, String> {
    import_real_files_cancellable(
        target_db_path,
        files,
        market_override,
        symbol_override,
        append_existing,
        None,
        None,
    )
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
pub fn import_real_files_cancellable(
    target_db_path: &Path,
    files: &[PathBuf],
    market_override: Option<&str>,
    symbol_override: Option<&str>,
    append_existing: bool,
    cancel: Option<&CancellationToken>,
    mut on_progress: Option<&mut dyn FnMut(usize, usize, &str)>,
) -> Result<IndexImportSummary, String> {
    if files.is_empty() {
        return Err("未提供可导入的真实数据文件。".to_string());
    }
    for f in files {
        if !f.is_file() {
            return Err(format!("真实数据文件不存在: {}", f.display()));
        }
    }
    let total = files.len();
    let mut idx = 0usize;
    import_streaming_files_cancellable(
        target_db_path,
        market_override,
        symbol_override,
        append_existing,
        false,
        cancel,
        || {
            if idx >= total {
                return Ok(None);
            }
            let file_path = files[idx].clone();
            if let Some(cb) = on_progress.as_deref_mut() {
                cb(idx, total, &file_path.to_string_lossy());
            }
            idx += 1;
            Ok(Some(file_path))
        },
    )
}

#[allow(clippy::too_many_arguments)]
pub fn import_streaming_files_cancellable<F>(
    target_db_path: &Path,
    market_override: Option<&str>,
    symbol_override: Option<&str>,
    append_existing: bool,
    delete_batch_after_ingest: bool,
    cancel: Option<&CancellationToken>,
    mut next_batch: F,
) -> Result<IndexImportSummary, String>
where
    F: FnMut() -> Result<Option<PathBuf>, String>,
{
    let t0 = Instant::now();
    if let Some(parent) = target_db_path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("create index parent dir: {e}"))?;
    }

    // Enforce single writer per logical index file so concurrent appenders never clobber each other.
    let write_lock = acquire_index_write_lock(target_db_path);
    let _write_guard = write_lock
        .lock()
        .map_err(|_| "index write lock poisoned".to_string())?;

    let existing_was_valid = matches!(check_index_schema(target_db_path)?, SchemaCheck::ValidV2);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let staging_path = target_db_path.with_extension(format!(
        "sqlite3.staging.{}.{}",
        std::process::id(),
        nanos
    ));

    // If appending to an existing valid v4 DB, snapshot it into staging first so original remains untouched on error.
    if append_existing && existing_was_valid {
        let src_conn =
            Connection::open(target_db_path).map_err(|e| format!("open existing index: {e}"))?;
        let _ = src_conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        drop(src_conn);
        fs::copy(target_db_path, &staging_path)
            .map_err(|e| format!("copy existing index to staging: {e}"))?;
    }

    struct ImportCounters {
        files_imported: Vec<String>,
        quotes_inserted: usize,
        quotes_deduplicated: usize,
        trades_inserted: usize,
        trades_deduplicated: usize,
        l2_frames_inserted: usize,
        l2_frames_deduplicated: usize,
        liquidations_inserted: usize,
        rows_read: usize,
        rows_accepted: usize,
        rows_rejected: usize,
        conflicts_detected: usize,
        first_error_line: Option<usize>,
        first_error_detail: Option<String>,
        markets: Vec<String>,
        symbols: Vec<String>,
    }

    let build_result: Result<ImportCounters, String> = (|| {
        let mut conn = init_index_db(&staging_path)?;
        conn.execute_batch("PRAGMA synchronous = OFF; PRAGMA cache_size = -65536;")
            .map_err(|e| format!("prep staging pragmas: {e}"))?;

        let mut counters = ImportCounters {
            files_imported: vec![],
            quotes_inserted: 0,
            quotes_deduplicated: 0,
            trades_inserted: 0,
            trades_deduplicated: 0,
            l2_frames_inserted: 0,
            l2_frames_deduplicated: 0,
            liquidations_inserted: 0,
            rows_read: 0,
            rows_accepted: 0,
            rows_rejected: 0,
            conflicts_detected: 0,
            first_error_line: None,
            first_error_detail: None,
            markets: vec![],
            symbols: vec![],
        };

        let tx = conn.transaction().map_err(|e| format!("begin import tx: {e}"))?;
        {
            let mut quote_stmt = tx
                .prepare_cached(
                    "INSERT OR IGNORE INTO quote_events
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
            let mut trade_lookup_stmt = tx
                .prepare_cached(
                    "SELECT price, qty FROM trade_events WHERE market = ?1 AND symbol = ?2 AND agg_trade_id = ?3",
                )
                .map_err(|e| format!("prep trade conflict lookup: {e}"))?;
            let mut l2_stmt = tx
                .prepare_cached(
                    "INSERT OR IGNORE INTO orderbook_frames
                     (market, symbol, ts_ns, exch_ts_ns, update_id, best_bid, best_ask, mid, spread, imb5, imb10,
                      bids_json, asks_json, health, source, source_chunk_id, source_file)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
                )
                .map_err(|e| format!("prep l2 insert: {e}"))?;
            let mut liq_stmt = tx
                .prepare_cached(
                    "INSERT OR IGNORE INTO liquidation_events
                     (market, symbol, ts_ns, exch_ts_ns, side, price, avg_price, orig_qty, filled_qty, notional_usdt, source, source_file)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                )
                .map_err(|e| format!("prep liquidation insert: {e}"))?;
            let mut conflict_stmt = tx
                .prepare_cached(
                    "INSERT INTO ingest_conflicts
                     (source_file, stream, event_key, reason, existing_payload, incoming_payload)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                )
                .map_err(|e| format!("prep conflict insert: {e}"))?;

            while let Some(file_path) = next_batch()? {
                if let Some(tok) = cancel {
                    if tok.is_cancelled() {
                        if delete_batch_after_ingest {
                            let _ = fs::remove_file(&file_path);
                        }
                        return Err("CANCELED".to_string());
                    }
                }
                if !file_path.is_file() {
                    return Err(format!("真实数据文件不存在: {}", file_path.display()));
                }
                let src_file_str = file_path.to_string_lossy().to_string();
                counters.files_imported.push(src_file_str.clone());
                let ext = file_path
                    .extension()
                    .and_then(|s| s.to_str())
                    .unwrap_or("")
                    .to_ascii_lowercase();
                let fallback_mkt = market_override
                    .map(normalize_market)
                    .unwrap_or_else(|| infer_market_from_path(&file_path));
                let fallback_sym = symbol_override
                    .map(|s| s.trim().to_ascii_uppercase())
                    .unwrap_or_else(|| "UNKNOWN".to_string());

                let file = File::open(&file_path)
                    .map_err(|e| format!("open {}: {e}", file_path.display()))?;

                if ext == "csv" {
                    let mut rdr = csv::ReaderBuilder::new()
                        .has_headers(true)
                        .flexible(true)
                        .from_reader(file);
                    let headers = match rdr.headers() {
                        Ok(h) => h.iter().map(|c| c.trim().to_ascii_lowercase()).collect::<Vec<_>>(),
                        Err(e) => {
                            counters.rows_rejected += 1;
                            if counters.first_error_line.is_none() {
                                counters.first_error_line = Some(1);
                                counters.first_error_detail = Some(format!("CSV header error: {e}"));
                            }
                            continue;
                        }
                    };
                    let col_idx = |names: &[&str]| -> Option<usize> {
                        for n in names {
                            if let Some(pos) = headers.iter().position(|c| c == n) {
                                return Some(pos);
                            }
                        }
                        None
                    };
                    let idx_ts = col_idx(&["receive_time_utc_ns", "ts_recv_ns", "ts_ns", "timestamp_ns"]);
                    let idx_exch = col_idx(&["event_time_utc_ns", "ts_event_ns", "trade_time_utc_ns", "exch_ts_ns"]);
                    let idx_bid = col_idx(&["best_bid", "best_bid_price", "bid_price", "bid", "bid_0_px"]);
                    let idx_ask = col_idx(&["best_ask", "best_ask_price", "ask_price", "ask", "ask_0_px"]);
                    let idx_mid = col_idx(&["mid_price", "mid"]);
                    let idx_mkt = col_idx(&["market"]);
                    let idx_sym = col_idx(&["symbol"]);
                    let idx_src = col_idx(&["source"]);
                    let idx_state = col_idx(&["state", "health"]);

                    let (Some(i_ts), Some(i_bid), Some(i_ask)) = (idx_ts, idx_bid, idx_ask) else {
                        counters.rows_rejected += 1;
                        if counters.first_error_line.is_none() {
                            counters.first_error_line = Some(1);
                            counters.first_error_detail = Some("CSV 缺少必要列 (ts/bid/ask)".to_string());
                        }
                        continue;
                    };
                    for (rec_idx, rec_res) in rdr.records().enumerate() {
                        if rec_idx % 2048 == 0 {
                            if let Some(tok) = cancel {
                                if tok.is_cancelled() {
                                    return Err("CANCELED".to_string());
                                }
                            }
                        }
                        counters.rows_read += 1;
                        let rec = match rec_res {
                            Ok(r) => r,
                            Err(e) => {
                                counters.rows_rejected += 1;
                                if counters.first_error_line.is_none() {
                                    counters.first_error_line = Some(rec_idx + 2);
                                    counters.first_error_detail = Some(format!("CSV parse error: {e}"));
                                }
                                continue;
                            }
                        };
                        let ts = match rec.get(i_ts).and_then(|s| s.trim().parse::<i64>().ok()) {
                            Some(v) => v,
                            None => {
                                counters.rows_rejected += 1;
                                if counters.first_error_line.is_none() {
                                    counters.first_error_line = Some(rec_idx + 2);
                                    counters.first_error_detail = Some("CSV 缺少有效时间戳".to_string());
                                }
                                continue;
                            }
                        };
                        let exch_ts: Option<i64> = idx_exch
                            .and_then(|i| rec.get(i))
                            .and_then(|s| s.trim().parse::<i64>().ok())
                            .filter(|v| *v > 0);
                        let bid = match rec.get(i_bid).and_then(|s| s.trim().parse::<f64>().ok()) {
                            Some(v) if v.is_finite() => v,
                            _ => {
                                counters.rows_rejected += 1;
                                continue;
                            }
                        };
                        let ask = match rec.get(i_ask).and_then(|s| s.trim().parse::<f64>().ok()) {
                            Some(v) if v.is_finite() => v,
                            _ => {
                                counters.rows_rejected += 1;
                                continue;
                            }
                        };
                        let mid = idx_mid
                            .and_then(|i| rec.get(i))
                            .and_then(|s| s.trim().parse::<f64>().ok())
                            .filter(|v| v.is_finite())
                            .unwrap_or(0.5 * (bid + ask));
                        let mkt = market_override
                            .map(normalize_market)
                            .or_else(|| idx_mkt.and_then(|i| rec.get(i)).filter(|s| !s.trim().is_empty()).map(normalize_market))
                            .unwrap_or_else(|| fallback_mkt.clone());
                        let sym = symbol_override
                            .map(|s| s.trim().to_ascii_uppercase())
                            .or_else(|| idx_sym.and_then(|i| rec.get(i)).map(|s| s.trim().to_ascii_uppercase()))
                            .filter(|s| !s.is_empty())
                            .unwrap_or_else(|| fallback_sym.clone());
                        let src = idx_src
                            .and_then(|i| rec.get(i))
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .unwrap_or_else(|| "exported_csv".to_string());
                        let health = health_from_state_str(idx_state.and_then(|i| rec.get(i)));
                        let changed = quote_stmt
                            .execute(params![mkt, sym, ts, exch_ts, bid, ask, mid, health, src, src_file_str])
                            .map_err(|e| format!("insert csv quote: {e}"))?;
                        counters.rows_accepted += 1;
                        if changed > 0 {
                            counters.quotes_inserted += 1;
                        } else {
                            counters.quotes_deduplicated += 1;
                        }
                    }
                    continue;
                }

                // JSONL / NDJSON parser
                let reader = BufReader::new(file);
                for (line_idx, line_res) in reader.lines().enumerate() {
                    if line_idx % 2048 == 0 {
                        if let Some(tok) = cancel {
                            if tok.is_cancelled() {
                                return Err("CANCELED".to_string());
                            }
                        }
                    }
                    let line = match line_res {
                        Ok(l) => l,
                        Err(e) => {
                            counters.rows_read += 1;
                            counters.rows_rejected += 1;
                            if counters.first_error_line.is_none() {
                                counters.first_error_line = Some(line_idx + 1);
                                counters.first_error_detail = Some(format!("I/O read error: {e}"));
                            }
                            continue;
                        }
                    };
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    counters.rows_read += 1;
                    let obj: serde_json::Value = match serde_json::from_str::<serde_json::Value>(trimmed) {
                        Ok(v) if v.is_object() => v,
                        Ok(_) => {
                            counters.rows_rejected += 1;
                            if counters.first_error_line.is_none() {
                                counters.first_error_line = Some(line_idx + 1);
                                counters.first_error_detail = Some("JSON 行非对象类型".to_string());
                            }
                            continue;
                        }
                        Err(e) => {
                            counters.rows_rejected += 1;
                            if counters.first_error_line.is_none() {
                                counters.first_error_line = Some(line_idx + 1);
                                counters.first_error_detail = Some(format!("JSON 解析失败: {e}"));
                            }
                            continue;
                        }
                    };

                    let mkt = market_override
                        .map(normalize_market)
                        .or_else(|| obj.get("market").and_then(|v| v.as_str()).filter(|s| !s.trim().is_empty()).map(normalize_market))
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

                    let stream_str = obj
                        .get("stream")
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    let state_str = obj
                        .get("book_state")
                        .or_else(|| obj.get("state"))
                        .and_then(|v| v.as_str());

                    // 0) Doc 22 Item 1 hard gate: NEVER import raw incremental diff_depth / DepthUpdateEvent rows
                    //    as full L2 orderbook frames or derived BBO quotes!
                    let state_is_synced = state_str
                        .map(|s| matches!(s.trim().to_ascii_uppercase().as_str(), "SYNCHRONIZED" | "LIVE" | "OK"))
                        .unwrap_or(false);
                    let is_raw_incremental_depth = record_type == "DepthUpdateEvent"
                        || record_type == "depth_update"
                        || (stream_str == "diff_depth" && record_type != "orderbook_frame" && !state_is_synced);
                    if is_raw_incremental_depth {
                        counters.rows_rejected += 1;
                        if counters.first_error_line.is_none() {
                            counters.first_error_line = Some(line_idx + 1);
                            counters.first_error_detail = Some(
                                "拒绝直接导入原始增量 DepthUpdateEvent/diff_depth：必须先以基线快照桥接重建同步 L2 盘口。"
                                    .to_string(),
                            );
                        }
                        continue;
                    }

                    // 1) Synchronized L2 orderbook frame (Recorder query_orderbook or bridged archive exporter)
                    if record_type == "orderbook_frame"
                        || record_type == "OrderBookSnapshotEvent"
                        || (obj.get("bids").is_some() && obj.get("asks").is_some())
                    {
                        let ts = match parse_i64_val(
                            obj.get("receive_time_utc_ns")
                                .or_else(|| obj.get("ts_recv_ns"))
                                .or_else(|| obj.get("ts_ns")),
                        ) {
                            Some(v) => v,
                            None => {
                                counters.rows_rejected += 1;
                                continue;
                            }
                        };
                        let exch_ts: Option<i64> = parse_i64_val(
                            obj.get("event_time_utc_ns")
                                .or_else(|| obj.get("ts_event_ns"))
                                .or_else(|| obj.get("transaction_time_utc_ns"))
                                .or_else(|| obj.get("exchange_event_time_ns"))
                                .or_else(|| obj.get("exchange_transaction_time_ns")),
                        )
                        .or_else(|| {
                            parse_i64_val(
                                obj.get("exchange_transaction_time_ms")
                                    .or_else(|| obj.get("exchange_event_time_ms")),
                            )
                            .map(|ms| ms.saturating_mul(1_000_000))
                        })
                        .filter(|v| *v > 0);
                        let update_id = parse_i64_val(
                            obj.get("update_id")
                                .or_else(|| obj.get("last_update_id"))
                                .or_else(|| obj.get("final_update_id")),
                        )
                        .unwrap_or(0);
                        if update_id <= 0 {
                            counters.rows_rejected += 1;
                            if counters.first_error_line.is_none() {
                                counters.first_error_line = Some(line_idx + 1);
                                counters.first_error_detail = Some(
                                    "拒绝缺少有效 update_id (>0) 的盘口帧：请先完成基线快照桥接重建。"
                                        .to_string(),
                                );
                            }
                            continue;
                        }
                        let bids = parse_levels(obj.get("bids"));
                        let asks = parse_levels(obj.get("asks"));
                        if bids.is_empty()
                            || asks.is_empty()
                            || bids[0][0] <= 0.0
                            || bids[0][1] <= 0.0
                            || asks[0][0] <= 0.0
                            || asks[0][1] <= 0.0
                        {
                            counters.rows_rejected += 1;
                            if counters.first_error_line.is_none() {
                                counters.first_error_line = Some(line_idx + 1);
                                counters.first_error_detail = Some(
                                    "拒绝无效盘口档位（空盘口或零/负数量顶档）。".to_string(),
                                );
                            }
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
                        let health = health_from_state_str(state_str);
                        let chunk_id = obj
                            .get("source_chunk_id")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        let bids_json = serde_json::to_string(&bids).unwrap_or_else(|_| "[]".to_string());
                        let asks_json = serde_json::to_string(&asks).unwrap_or_else(|_| "[]".to_string());

                        let l2_changed = l2_stmt
                            .execute(params![
                                mkt, sym, ts, exch_ts, update_id, best_bid, best_ask, mid, spread,
                                imb5, imb10, bids_json, asks_json, health, source_str, chunk_id, src_file_str
                            ])
                            .map_err(|e| format!("insert l2 frame: {e}"))?;
                        counters.rows_accepted += 1;
                        if l2_changed > 0 {
                            counters.l2_frames_inserted += 1;
                        } else {
                            counters.l2_frames_deduplicated += 1;
                        }

                        // Only derive top-of-book quote from verified healthy, non-crossed synchronized L2 frames
                        // and tag source distinctly from independent book_ticker quotes.
                        if health == 1 && best_bid > 0.0 && best_ask > 0.0 && best_bid < best_ask {
                            let derived_src = format!("{source_str}:l2_derived_bbo");
                            let q_changed = quote_stmt
                                .execute(params![
                                    mkt, sym, ts, exch_ts, best_bid, best_ask, mid, health, derived_src, src_file_str
                                ])
                                .map_err(|e| format!("insert l2 top quote: {e}"))?;
                            if q_changed > 0 {
                                counters.quotes_inserted += 1;
                            } else {
                                counters.quotes_deduplicated += 1;
                            }
                        }
                        continue;
                    }

                    // 2) Liquidation / forceOrder record
                    if record_type == "liquidation"
                        || record_type == "LiquidationEvent"
                        || obj.get("stream").and_then(|v| v.as_str()) == Some("liquidation")
                    {
                        let ts = match parse_i64_val(
                            obj.get("receive_time_utc_ns")
                                .or_else(|| obj.get("ts_recv_ns"))
                                .or_else(|| obj.get("trade_time_utc_ns"))
                                .or_else(|| obj.get("event_time_utc_ns")),
                        ) {
                            Some(v) => v,
                            None => {
                                counters.rows_rejected += 1;
                                continue;
                            }
                        };
                        let exch_ts = parse_i64_val(
                            obj.get("trade_time_utc_ns")
                                .or_else(|| obj.get("event_time_utc_ns"))
                                .or_else(|| obj.get("ts_event_ns")),
                        )
                        .or_else(|| parse_i64_val(obj.get("trade_time_ms")).map(|ms| ms.saturating_mul(1_000_000)))
                        .unwrap_or(ts);
                        let side = obj
                            .get("side")
                            .and_then(|v| v.as_str())
                            .unwrap_or("UNKNOWN")
                            .trim()
                            .to_ascii_uppercase();
                        let price = parse_f64_val(obj.get("price")).unwrap_or(0.0);
                        let avg_price = parse_f64_val(obj.get("average_price").or_else(|| obj.get("avg_price")))
                            .filter(|v| *v > 0.0)
                            .unwrap_or(price);
                        let orig_qty = parse_f64_val(
                            obj.get("original_quantity")
                                .or_else(|| obj.get("orig_qty"))
                                .or_else(|| obj.get("quantity")),
                        )
                        .unwrap_or(0.0);
                        let filled_qty = parse_f64_val(
                            obj.get("accumulated_filled_quantity")
                                .or_else(|| obj.get("last_filled_quantity"))
                                .or_else(|| obj.get("filled_qty"))
                                .or_else(|| obj.get("quantity")),
                        )
                        .unwrap_or(orig_qty);
                        let notional = (avg_price * filled_qty).abs();
                        let changed = liq_stmt
                            .execute(params![
                                mkt, sym, ts, exch_ts, side, price, avg_price, orig_qty, filled_qty,
                                notional, source_str, src_file_str
                            ])
                            .map_err(|e| format!("insert liquidation: {e}"))?;
                        counters.rows_accepted += 1;
                        if changed > 0 {
                            counters.liquidations_inserted += 1;
                        }
                        continue;
                    }

                    // 3) Trade / AggTrade record
                    if record_type == "agg_trade"
                        || record_type == "AggTradeEvent"
                        || obj.get("agg_trade_id").is_some()
                        || obj.get("aggregate_trade_id").is_some()
                    {
                        let ts = match parse_i64_val(
                            obj.get("receive_time_utc_ns")
                                .or_else(|| obj.get("ts_recv_ns"))
                                .or_else(|| obj.get("trade_time_utc_ns"))
                                .or_else(|| obj.get("ts_event_ns")),
                        ) {
                            Some(v) => v,
                            None => {
                                counters.rows_rejected += 1;
                                continue;
                            }
                        };
                        let exch_ts = parse_i64_val(
                            obj.get("trade_time_utc_ns")
                                .or_else(|| obj.get("trade_time_ns"))
                                .or_else(|| obj.get("ts_event_ns"))
                                .or_else(|| obj.get("event_time_utc_ns")),
                        )
                        .or_else(|| parse_i64_val(obj.get("trade_time_ms")).map(|ms| ms.saturating_mul(1_000_000)))
                        .unwrap_or(ts);
                        let price = match parse_f64_val(obj.get("price")) {
                            Some(v) => v,
                            None => {
                                counters.rows_rejected += 1;
                                continue;
                            }
                        };
                        let qty = match parse_f64_val(obj.get("quantity").or_else(|| obj.get("qty"))) {
                            Some(v) => v,
                            None => {
                                counters.rows_rejected += 1;
                                continue;
                            }
                        };
                        let agg_id = obj
                            .get("agg_trade_id")
                            .or_else(|| obj.get("aggregate_trade_id"))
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
                                mkt, sym, agg_id, ts, exch_ts, price, qty, buyer_is_maker, health, source_str, src_file_str
                            ])
                            .map_err(|e| format!("insert trade: {e}"))?;
                        counters.rows_accepted += 1;
                        if changed > 0 {
                            counters.trades_inserted += 1;
                        } else {
                            counters.trades_deduplicated += 1;
                            if let Ok(Some((ex_px, ex_qty))) = trade_lookup_stmt
                                .query_row(params![mkt, sym, agg_id], |r| Ok((r.get::<_, f64>(0)?, r.get::<_, f64>(1)?)))
                                .optional()
                            {
                                if (ex_px - price).abs() > 1e-12 || (ex_qty - qty).abs() > 1e-12 {
                                    counters.conflicts_detected += 1;
                                    let _ = conflict_stmt.execute(params![
                                        src_file_str,
                                        "agg_trade",
                                        agg_id,
                                        "SAME_KEY_DIFFERENT_PAYLOAD",
                                        format!("price={ex_px},qty={ex_qty}"),
                                        format!("price={price},qty={qty}")
                                    ]);
                                }
                            }
                        }
                        continue;
                    }

                    // 4) Quote / BookTickerEvent (supports both Recorder & bq_feed event_to_dict field names!)
                    if record_type == "BookTickerEvent"
                        || record_type == "book_ticker"
                        || obj.get("stream").and_then(|v| v.as_str()) == Some("book_ticker")
                        || (obj.get("best_bid_price").is_some() && obj.get("best_ask_price").is_some())
                        || (obj.get("best_bid").is_some() && obj.get("best_ask").is_some())
                        || (obj.get("bid_price").is_some() && obj.get("ask_price").is_some())
                    {
                        let ts = match parse_i64_val(
                            obj.get("receive_time_utc_ns")
                                .or_else(|| obj.get("ts_recv_ns"))
                                .or_else(|| obj.get("ts_ns")),
                        ) {
                            Some(v) => v,
                            None => {
                                counters.rows_rejected += 1;
                                continue;
                            }
                        };
                        let exch_ts: Option<i64> = parse_i64_val(
                            obj.get("event_time_utc_ns")
                                .or_else(|| obj.get("exchange_transaction_time_ns"))
                                .or_else(|| obj.get("exchange_event_time_ns"))
                                .or_else(|| obj.get("ts_event_ns")),
                        )
                        .or_else(|| {
                            parse_i64_val(
                                obj.get("exchange_transaction_time_ms")
                                    .or_else(|| obj.get("exchange_event_time_ms")),
                            )
                            .map(|ms| ms.saturating_mul(1_000_000))
                        })
                        .filter(|v| *v > 0);
                        let bid = match parse_f64_val(
                            obj.get("best_bid_price")
                                .or_else(|| obj.get("best_bid"))
                                .or_else(|| obj.get("bid_price")),
                        ) {
                            Some(v) => v,
                            None => {
                                counters.rows_rejected += 1;
                                continue;
                            }
                        };
                        let ask = match parse_f64_val(
                            obj.get("best_ask_price")
                                .or_else(|| obj.get("best_ask"))
                                .or_else(|| obj.get("ask_price")),
                        ) {
                            Some(v) => v,
                            None => {
                                counters.rows_rejected += 1;
                                continue;
                            }
                        };
                        let mid = parse_f64_val(obj.get("mid_price").or_else(|| obj.get("mid")))
                            .unwrap_or(0.5 * (bid + ask));
                        let health =
                            health_from_state_str(obj.get("state").and_then(|v| v.as_str()));
                        let q_changed = quote_stmt
                            .execute(params![
                                mkt, sym, ts, exch_ts, bid, ask, mid, health, source_str, src_file_str
                            ])
                            .map_err(|e| format!("insert bbo quote: {e}"))?;
                        counters.rows_accepted += 1;
                        if q_changed > 0 {
                            counters.quotes_inserted += 1;
                        } else {
                            counters.quotes_deduplicated += 1;
                        }
                        continue;
                    }

                    // Unrecognized JSON row -> count as rejected so malformed/unsupported files cannot silently wipe index
                    counters.rows_rejected += 1;
                    if counters.first_error_line.is_none() {
                        counters.first_error_line = Some(line_idx + 1);
                        counters.first_error_detail = Some(format!("不支持的记录类型: '{record_type}'"));
                    }
                }
                if delete_batch_after_ingest {
                    let _ = fs::remove_file(&file_path);
                }
            }
        }

        if counters.files_imported.is_empty() {
            tx.rollback().map_err(|e| format!("rollback empty stream import: {e}"))?;
            drop(conn);
            return Err("所选时窗内无已下载并校验通过的归档事件可建立索引。".to_string());
        }

        // CRITICAL SAFETY: If zero valid rows were accepted and any row was rejected (e.g. malformed file),
        // abort staging WITHOUT overwriting an existing live index!
        if counters.rows_accepted == 0 && counters.rows_rejected > 0 {
            tx.rollback().map_err(|e| format!("rollback failed import: {e}"))?;
            drop(conn);
            return Ok(counters);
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

        {
            let mut ms = conn
                .prepare(
                    "SELECT DISTINCT market FROM (
                        SELECT market FROM quote_events
                        UNION SELECT market FROM trade_events
                        UNION SELECT market FROM orderbook_frames
                        UNION SELECT market FROM liquidation_events
                     ) ORDER BY market ASC",
                )
                .map_err(|e| format!("list markets: {e}"))?;
            for m in ms.query_map([], |r| r.get::<_, String>(0)).map_err(|e| e.to_string())?.flatten() {
                counters.markets.push(m);
            }
        }
        {
            let mut ss = conn
                .prepare(
                    "SELECT DISTINCT symbol FROM (
                        SELECT symbol FROM quote_events
                        UNION SELECT symbol FROM trade_events
                        UNION SELECT symbol FROM orderbook_frames
                        UNION SELECT symbol FROM liquidation_events
                     ) ORDER BY symbol ASC",
                )
                .map_err(|e| format!("list symbols: {e}"))?;
            for s in ss.query_map([], |r| r.get::<_, String>(0)).map_err(|e| e.to_string())?.flatten() {
                counters.symbols.push(s);
            }
        }

        // Flush WAL and switch staging DB to single-file DELETE mode before atomic rename
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode = DELETE;")
            .map_err(|e| format!("checkpoint staging: {e}"))?;
        drop(conn);
        let _ = fs::remove_file(format!("{}-wal", staging_path.to_string_lossy()));
        let _ = fs::remove_file(format!("{}-shm", staging_path.to_string_lossy()));

        Ok(counters)
    })();

    match build_result {
        Ok(c) => {
            if c.rows_accepted == 0 && c.rows_rejected > 0 {
                // Preserve existing index untouched!
                let _ = fs::remove_file(&staging_path);
                let _ = fs::remove_file(format!("{}-wal", staging_path.to_string_lossy()));
                let _ = fs::remove_file(format!("{}-shm", staging_path.to_string_lossy()));
                return Ok(IndexImportSummary {
                    status: if existing_was_valid {
                        "REJECTED_PRESERVED_EXISTING".to_string()
                    } else {
                        "REJECTED_NO_VALID_ROWS".to_string()
                    },
                    index_path: target_db_path.to_string_lossy().to_string(),
                    schema_version: INDEX_SCHEMA_VERSION.to_string(),
                    files_imported: c.files_imported,
                    quotes_inserted: 0,
                    quotes_deduplicated: 0,
                    trades_inserted: 0,
                    trades_deduplicated: 0,
                    l2_frames_inserted: 0,
                    l2_frames_deduplicated: 0,
                    liquidations_inserted: 0,
                    rows_read: c.rows_read,
                    rows_accepted: 0,
                    rows_rejected: c.rows_rejected,
                    conflicts_detected: 0,
                    first_error_line: c.first_error_line,
                    first_error_detail: c.first_error_detail,
                    markets: vec![],
                    symbols: vec![],
                    elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                });
            }

            if let Some(tok) = cancel {
                if tok.is_cancelled() {
                    let _ = fs::remove_file(&staging_path);
                    return Err("CANCELED".to_string());
                }
            }

            // Safe swap: remove stale WAL/SHM sidecars, then atomically replace target
            // (On Windows, if target is held by an active reader, keep backup so failure never deletes target!)
            let _ = fs::remove_file(format!("{}-wal", target_db_path.to_string_lossy()));
            let _ = fs::remove_file(format!("{}-shm", target_db_path.to_string_lossy()));
            if let Err(_first_err) = fs::rename(&staging_path, target_db_path) {
                let backup_path = target_db_path.with_extension(format!("sqlite3.bak.{}", std::process::id()));
                if target_db_path.is_file() {
                    fs::rename(target_db_path, &backup_path)
                        .map_err(|e| format!("atomic backup before swap: {e}"))?;
                }
                match fs::rename(&staging_path, target_db_path) {
                    Ok(()) => {
                        let _ = fs::remove_file(&backup_path);
                    }
                    Err(swap_err) => {
                        if backup_path.is_file() {
                            let _ = fs::rename(&backup_path, target_db_path);
                        }
                        let _ = fs::remove_file(&staging_path);
                        return Err(format!("atomic swap index db (old index preserved): {swap_err}"));
                    }
                }
            }
            Ok(IndexImportSummary {
                status: if c.rows_rejected > 0 || c.conflicts_detected > 0 {
                    "OK_WITH_WARNINGS".to_string()
                } else {
                    "OK".to_string()
                },
                index_path: target_db_path.to_string_lossy().to_string(),
                schema_version: INDEX_SCHEMA_VERSION.to_string(),
                files_imported: c.files_imported,
                quotes_inserted: c.quotes_inserted,
                quotes_deduplicated: c.quotes_deduplicated,
                trades_inserted: c.trades_inserted,
                trades_deduplicated: c.trades_deduplicated,
                l2_frames_inserted: c.l2_frames_inserted,
                l2_frames_deduplicated: c.l2_frames_deduplicated,
                liquidations_inserted: c.liquidations_inserted,
                rows_read: c.rows_read,
                rows_accepted: c.rows_accepted,
                rows_rejected: c.rows_rejected,
                conflicts_detected: c.conflicts_detected,
                first_error_line: c.first_error_line,
                first_error_detail: c.first_error_detail,
                markets: c.markets,
                symbols: c.symbols,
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
           AND {ts_col} IS NOT NULL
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
             WHERE market = ?1 AND symbol = ?2 AND {ts_col} IS NOT NULL AND {ts_col} >= ?3 AND {ts_col} < ?4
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
    // P0 Causal Separation:
    // - Visibility gate: in StrategyVisible mode, strictly filter `ts_ns <= visible_cutoff_ns` (receive/visible clock).
    // - Candle bucketing & intra-bar ordering: ALWAYS bucket by exchange trade time (`exch_ts_ns`) and order by
    //   `(exch_ts_ns ASC, CAST(agg_trade_id AS INTEGER) ASC, agg_trade_id ASC)` so same-timestamp open/close are
    //   deterministic and trades received after minute close never leak into earlier cursor T or corrupt minute bars!
    let vis_col = clock_mode.ts_column();
    let eff_end = effective_upper_exclusive(end_ns, visible_cutoff_ns);

    let sql = format!(
        "SELECT ts_ns, exch_ts_ns, agg_trade_id, price, qty, buyer_is_maker, health, source
         FROM trade_events
         WHERE market = ?1 AND symbol = ?2
           AND (?3 IS NULL OR {vis_col} >= ?3)
           AND (?4 IS NULL OR {vis_col} < ?4)
         ORDER BY exch_ts_ns ASC, CAST(agg_trade_id AS INTEGER) ASC, agg_trade_id ASC"
    );
    let mut stmt = conn.prepare(&sql).map_err(|e| format!("prep trade klines: {e}"))?;
    let rows = stmt
        .query_map(params![norm_mkt, norm_sym, start_ns, eff_end], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, f64>(3)?,
                r.get::<_, f64>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, String>(7)?,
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
        buy_notional: f64,
        sell_notional: f64,
        pv_sum: f64,
        count: usize,
        min_health: i64,
        max_recv_ts: i64,
        source: String,
    }

    let mut map: BTreeMap<i64, BarAcc> = BTreeMap::new();
    let mut total_trades = 0usize;
    let mut total_volume = 0.0f64;
    let mut min_ts: Option<i64> = None;
    let mut max_ts: Option<i64> = None;

    for row in rows {
        let (recv_ts, exch_ts, price, qty, buyer_is_maker, health, src) =
            row.map_err(|e| format!("read trade row: {e}"))?;
        let vis_ts = match clock_mode {
            ClockMode::StrategyVisible => recv_ts,
            ClockMode::ExchangeDiagnostic => exch_ts,
        };
        total_trades += 1;
        total_volume += qty;
        if min_ts.map(|m| vis_ts < m).unwrap_or(true) {
            min_ts = Some(vis_ts);
        }
        if max_ts.map(|m| vis_ts > m).unwrap_or(true) {
            max_ts = Some(vis_ts);
        }
        let bkt = exch_ts.div_euclid(bar_ns) * bar_ns;
        let notional = price * qty;
        let (bv, sv, bn, sn) = if buyer_is_maker == 0 {
            (qty, 0.0, notional, 0.0)
        } else {
            (0.0, qty, 0.0, notional)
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
                acc.buy_notional += bn;
                acc.sell_notional += sn;
                acc.pv_sum += notional;
                acc.count += 1;
                if health < acc.min_health {
                    acc.min_health = health;
                }
                if recv_ts > acc.max_recv_ts {
                    acc.max_recv_ts = recv_ts;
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
                        buy_notional: bn,
                        sell_notional: sn,
                        pv_sum: notional,
                        count: 1,
                        min_health: health,
                        max_recv_ts: recv_ts,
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
            .map(|cut| close_ts > cut)
            .unwrap_or(false);
        let late_revision = !is_forming && acc.max_recv_ts >= close_ts;
        let bar_status = if is_forming {
            "forming"
        } else if late_revision {
            "late_revision"
        } else {
            "closed"
        };
        let vwap = if acc.volume > 0.0 {
            acc.pv_sum / acc.volume
        } else {
            acc.close
        };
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
            buy_notional: acc.buy_notional,
            sell_notional: acc.sell_notional,
            vwap,
            trade_count: acc.count,
            is_forming,
            late_revision,
            bar_status: bar_status.to_string(),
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
                missing_exchange_ts_count: 0,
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
                missing_exchange_ts_count: 0,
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

    let missing_exch_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM orderbook_frames WHERE market = ?1 AND symbol = ?2 AND exch_ts_ns IS NULL",
            params![norm_mkt, norm_sym],
            |r| r.get(0),
        )
        .unwrap_or(0);

    let count_sql = format!(
        "SELECT MIN({ts_col}), MAX({ts_col}), COUNT(*) FROM orderbook_frames
         WHERE market = ?1 AND symbol = ?2
           AND {ts_col} IS NOT NULL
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
           AND {ts_col} IS NOT NULL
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
                exch_ts_ns: r.get::<_, Option<i64>>(1)?.map(|v| v.to_string()),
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

    let warn = if matches!(clock_mode, ClockMode::ExchangeDiagnostic) && missing_exch_count > 0 {
        Some(format!(
            "交易所诊断时钟：共有 {missing_exch_count} 帧盘口缺少原始交易所时间戳（已留空且不以接收时间替代）。"
        ))
    } else {
        None
    };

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
        missing_exchange_ts_count: missing_exch_count as usize,
        returned_frames: frames.len(),
        query_ms: t0.elapsed().as_secs_f64() * 1000.0,
        warning: warn,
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

/// Strict backward as-of orderbook lookup bounded by `(market, symbol, max_age_ns)` and health status.
/// Never returns a future frame before frame 0 and never silently carries a stale book across hours/gaps!
pub fn query_l2_as_of(
    db_path: &Path,
    market: &str,
    symbol: &str,
    clock_mode: ClockMode,
    cursor_ts_ns: i64,
    max_age_ns: i64,
) -> Result<L2AsOfResponse, String> {
    let norm_mkt = normalize_market(market);
    let norm_sym = symbol.trim().to_ascii_uppercase();
    if !matches!(check_index_schema(db_path)?, SchemaCheck::ValidV2) {
        return Ok(L2AsOfResponse {
            status: "NO_ORDERBOOK".to_string(),
            clock_mode: clock_mode.as_str().to_string(),
            market: norm_mkt,
            symbol: norm_sym,
            cursor_ts_ns: cursor_ts_ns.to_string(),
            max_age_ns: max_age_ns.to_string(),
            age_ns: None,
            stale: true,
            frame: None,
            available_window_min_ns: None,
            available_window_max_ns: None,
            total_frames_for_symbol: 0,
            missing_exchange_ts_count: 0,
            message: Some("索引为空，尚无已导入盘口帧。".to_string()),
        });
    }
    let conn = Connection::open(db_path).map_err(|e| format!("open sqlite index: {e}"))?;
    let ts_col = clock_mode.ts_column();
    let total_all_frames: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM orderbook_frames WHERE market = ?1 AND symbol = ?2",
            params![norm_mkt, norm_sym],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let missing_exch_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM orderbook_frames WHERE market = ?1 AND symbol = ?2 AND exch_ts_ns IS NULL",
            params![norm_mkt, norm_sym],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let (min_ts, max_ts, total_frames): (Option<i64>, Option<i64>, i64) = conn
        .query_row(
            &format!(
                "SELECT MIN({ts_col}), MAX({ts_col}), COUNT(*) FROM orderbook_frames
                 WHERE market = ?1 AND symbol = ?2 AND {ts_col} IS NOT NULL"
            ),
            params![norm_mkt, norm_sym],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(|e| format!("l2 bounds: {e}"))?;

    if total_frames == 0 {
        let is_missing_exch = matches!(clock_mode, ClockMode::ExchangeDiagnostic) && total_all_frames > 0;
        return Ok(L2AsOfResponse {
            status: if is_missing_exch { "MISSING_EXCHANGE_TIME" } else { "NO_ORDERBOOK" }.to_string(),
            clock_mode: clock_mode.as_str().to_string(),
            market: norm_mkt,
            symbol: norm_sym,
            cursor_ts_ns: cursor_ts_ns.to_string(),
            max_age_ns: max_age_ns.to_string(),
            age_ns: None,
            stale: true,
            frame: None,
            available_window_min_ns: None,
            available_window_max_ns: None,
            total_frames_for_symbol: total_all_frames as usize,
            missing_exchange_ts_count: missing_exch_count as usize,
            message: Some(if is_missing_exch {
                format!("当前标的共 {total_all_frames} 帧盘口全部缺少原始交易所时间戳（已留空，请切换“策略可见时间”查看）。")
            } else {
                "当前标的尚未导入盘口帧。".to_string()
            }),
        });
    }

    let sql = format!(
        "SELECT ts_ns, exch_ts_ns, update_id, best_bid, best_ask, mid, spread, imb5, imb10,
                bids_json, asks_json, health, source, source_chunk_id
         FROM orderbook_frames
         WHERE market = ?1 AND symbol = ?2 AND {ts_col} IS NOT NULL AND {ts_col} <= ?3
         ORDER BY {ts_col} DESC, update_id DESC
         LIMIT 1"
    );
    let rec: Option<L2FrameRecord> = conn
        .query_row(&sql, params![norm_mkt, norm_sym, cursor_ts_ns], |r| {
            let bids_str: String = r.get(9)?;
            let asks_str: String = r.get(10)?;
            Ok(L2FrameRecord {
                ts_ns: r.get::<_, i64>(0)?.to_string(),
                exch_ts_ns: r.get::<_, Option<i64>>(1)?.map(|v| v.to_string()),
                update_id: r.get::<_, i64>(2)?.to_string(),
                best_bid: r.get(3)?,
                best_ask: r.get(4)?,
                mid: r.get(5)?,
                spread: r.get(6)?,
                imb5: r.get(7)?,
                imb10: r.get(8)?,
                bids: serde_json::from_str(&bids_str).unwrap_or_default(),
                asks: serde_json::from_str(&asks_str).unwrap_or_default(),
                health: r.get(11)?,
                source: r.get(12)?,
                source_chunk_id: r.get(13)?,
            })
        })
        .optional()
        .map_err(|e| format!("l2 as_of query: {e}"))?;

    match rec {
        None => Ok(L2AsOfResponse {
            status: "BEFORE_FIRST_FRAME".to_string(),
            clock_mode: clock_mode.as_str().to_string(),
            market: norm_mkt,
            symbol: norm_sym,
            cursor_ts_ns: cursor_ts_ns.to_string(),
            max_age_ns: max_age_ns.to_string(),
            age_ns: None,
            stale: true,
            frame: None,
            available_window_min_ns: min_ts.map(|v| v.to_string()),
            available_window_max_ns: max_ts.map(|v| v.to_string()),
            total_frames_for_symbol: total_frames as usize,
            missing_exchange_ts_count: missing_exch_count as usize,
            message: Some("当前游标早于首帧盘口到达时刻，盘口为空。".to_string()),
        }),
        Some(f) => {
            let f_ts = match clock_mode {
                ClockMode::StrategyVisible => f.ts_ns.parse::<i64>().unwrap_or(0),
                ClockMode::ExchangeDiagnostic => f
                    .exch_ts_ns
                    .as_deref()
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0),
            };
            let age = cursor_ts_ns.saturating_sub(f_ts);
            let stale = age > max_age_ns || f.health == 0;
            let status = if f.health == 0 {
                "GAP_CLEARED"
            } else if age > max_age_ns {
                "STALE_OUT_OF_WINDOW"
            } else {
                "OK"
            };
            let msg = if f.health == 0 {
                Some("盘口处于断流/失同步状态，已清空旧盘口等待快照接桥。".to_string())
            } else if age > max_age_ns {
                Some(format!(
                    "当前时段无新鲜盘口（最近观测距今 {:.1} 秒，超过鲜度上限）。",
                    (age as f64) / 1e9
                ))
            } else {
                None
            };
            Ok(L2AsOfResponse {
                status: status.to_string(),
                clock_mode: clock_mode.as_str().to_string(),
                market: norm_mkt,
                symbol: norm_sym,
                cursor_ts_ns: cursor_ts_ns.to_string(),
                max_age_ns: max_age_ns.to_string(),
                age_ns: Some(age.to_string()),
                stale,
                frame: if stale { None } else { Some(f) },
                available_window_min_ns: min_ts.map(|v| v.to_string()),
                available_window_max_ns: max_ts.map(|v| v.to_string()),
                total_frames_for_symbol: total_frames as usize,
                missing_exchange_ts_count: missing_exch_count as usize,
                message: msg,
            })
        }
    }
}

/// Cursor-paginated L2 frames query (supports > 2,000 / > 5,000 frames cleanly via `offset` & `limit`).
#[allow(clippy::too_many_arguments)]
pub fn query_l2_frames_paginated(
    db_path: &Path,
    market: &str,
    symbol: &str,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    clock_mode: ClockMode,
    visible_cutoff_ns: Option<i64>,
    limit: usize,
    offset: usize,
) -> Result<L2FramesResponse, String> {
    let t0 = Instant::now();
    let norm_mkt = normalize_market(market);
    let norm_sym = symbol.trim().to_ascii_uppercase();
    let max_rows = limit.clamp(1, 20_000) as i64;
    let off = offset as i64;
    if !matches!(check_index_schema(db_path)?, SchemaCheck::ValidV2) {
        return query_l2_frames(db_path, market, symbol, start_ns, end_ns, clock_mode, visible_cutoff_ns, limit);
    }
    let conn = Connection::open(db_path).map_err(|e| format!("open sqlite index: {e}"))?;
    let ts_col = clock_mode.ts_column();
    let eff_end = effective_upper_exclusive(end_ns, visible_cutoff_ns);
    let missing_exch_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM orderbook_frames WHERE market = ?1 AND symbol = ?2 AND exch_ts_ns IS NULL",
            params![norm_mkt, norm_sym],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let (min_ts, max_ts, total_frames): (Option<i64>, Option<i64>, i64) = conn
        .query_row(
            &format!(
                "SELECT MIN({ts_col}), MAX({ts_col}), COUNT(*) FROM orderbook_frames
                 WHERE market = ?1 AND symbol = ?2
                   AND {ts_col} IS NOT NULL
                   AND (?3 IS NULL OR {ts_col} >= ?3)
                   AND (?4 IS NULL OR {ts_col} < ?4)"
            ),
            params![norm_mkt, norm_sym, start_ns, eff_end],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(|e| format!("count l2 paginated: {e}"))?;

    let sql = format!(
        "SELECT ts_ns, exch_ts_ns, update_id, best_bid, best_ask, mid, spread, imb5, imb10,
                bids_json, asks_json, health, source, source_chunk_id
         FROM orderbook_frames
         WHERE market = ?1 AND symbol = ?2
           AND {ts_col} IS NOT NULL
           AND (?3 IS NULL OR {ts_col} >= ?3)
           AND (?4 IS NULL OR {ts_col} < ?4)
         ORDER BY {ts_col} ASC, update_id ASC
         LIMIT ?5 OFFSET ?6"
    );
    let mut stmt = conn.prepare(&sql).map_err(|e| format!("prep l2 paginated: {e}"))?;
    let rows = stmt
        .query_map(params![norm_mkt, norm_sym, start_ns, eff_end, max_rows, off], |r| {
            let bids_str: String = r.get(9)?;
            let asks_str: String = r.get(10)?;
            Ok(L2FrameRecord {
                ts_ns: r.get::<_, i64>(0)?.to_string(),
                exch_ts_ns: r.get::<_, Option<i64>>(1)?.map(|v| v.to_string()),
                update_id: r.get::<_, i64>(2)?.to_string(),
                best_bid: r.get(3)?,
                best_ask: r.get(4)?,
                mid: r.get(5)?,
                spread: r.get(6)?,
                imb5: r.get(7)?,
                imb10: r.get(8)?,
                bids: serde_json::from_str(&bids_str).unwrap_or_default(),
                asks: serde_json::from_str(&asks_str).unwrap_or_default(),
                health: r.get(11)?,
                source: r.get(12)?,
                source_chunk_id: r.get(13)?,
            })
        })
        .map_err(|e| format!("run l2 paginated: {e}"))?;
    let mut frames = Vec::new();
    for item in rows {
        frames.push(item.map_err(|e| format!("read l2 paginated: {e}"))?);
    }
    let warn = if matches!(clock_mode, ClockMode::ExchangeDiagnostic) && missing_exch_count > 0 {
        Some(format!(
            "交易所诊断时钟：共有 {missing_exch_count} 帧盘口缺少原始交易所时间戳（已留空且不以接收时间替代）。"
        ))
    } else {
        None
    };
    Ok(L2FramesResponse {
        status: if frames.is_empty() { "EMPTY".to_string() } else { "OK".to_string() },
        clock_mode: clock_mode.as_str().to_string(),
        market: norm_mkt,
        symbol: norm_sym,
        t0_ns: min_ts.unwrap_or(0).to_string(),
        t1_ns: max_ts.unwrap_or(0).to_string(),
        visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
        total_frames_in_window: total_frames as usize,
        missing_exchange_ts_count: missing_exch_count as usize,
        returned_frames: frames.len(),
        query_ms: t0.elapsed().as_secs_f64() * 1000.0,
        warning: warn,
        frames,
    })
}

/// Queries Taker notional flow, big trades (>= threshold USDT), and Top 20 trades strictly <= visible_cutoff_ns.
#[allow(clippy::too_many_arguments)]
pub fn query_trade_analytics(
    db_path: &Path,
    market: &str,
    symbol: &str,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    clock_mode: ClockMode,
    visible_cutoff_ns: Option<i64>,
    min_big_notional_usdt: f64,
) -> Result<TradeAnalyticsResponse, String> {
    let norm_mkt = normalize_market(market);
    let norm_sym = symbol.trim().to_ascii_uppercase();
    if !matches!(check_index_schema(db_path)?, SchemaCheck::ValidV2) {
        return Ok(TradeAnalyticsResponse {
            status: "EMPTY".to_string(),
            clock_mode: clock_mode.as_str().to_string(),
            market: norm_mkt,
            symbol: norm_sym,
            visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
            total_trades: 0,
            total_volume: 0.0,
            total_buy_notional: 0.0,
            total_sell_notional: 0.0,
            net_taker_notional: 0.0,
            large_100k_count: 0,
            large_500k_count: 0,
            large_1m_count: 0,
            big_trades: vec![],
            top_trades: vec![],
        });
    }
    let conn = Connection::open(db_path).map_err(|e| format!("open sqlite index: {e}"))?;
    let vis_col = clock_mode.ts_column();
    let eff_end = effective_upper_exclusive(end_ns, visible_cutoff_ns);
    let sql = format!(
        "SELECT agg_trade_id, ts_ns, exch_ts_ns, price, qty, buyer_is_maker, source
         FROM trade_events
         WHERE market = ?1 AND symbol = ?2
           AND (?3 IS NULL OR {vis_col} >= ?3)
           AND (?4 IS NULL OR {vis_col} < ?4)
         ORDER BY exch_ts_ns ASC, CAST(agg_trade_id AS INTEGER) ASC"
    );
    let mut stmt = conn.prepare(&sql).map_err(|e| format!("prep trade analytics: {e}"))?;
    let rows = stmt
        .query_map(params![norm_mkt, norm_sym, start_ns, eff_end], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, f64>(3)?,
                r.get::<_, f64>(4)?,
                r.get::<_, i64>(5)? != 0,
                r.get::<_, String>(6)?,
            ))
        })
        .map_err(|e| format!("run trade analytics: {e}"))?;

    let mut total_trades = 0usize;
    let mut total_volume = 0.0f64;
    let mut total_buy_notional = 0.0f64;
    let mut total_sell_notional = 0.0f64;
    let mut large_100k = 0usize;
    let mut large_500k = 0usize;
    let mut large_1m = 0usize;
    let mut big_trades: Vec<BigTradeRecord> = Vec::new();
    let mut top_candidates: Vec<BigTradeRecord> = Vec::new();

    for row in rows {
        let (agg_id, ts_ns, exch_ts_ns, price, qty, buyer_is_maker, source) =
            row.map_err(|e| format!("read analytics row: {e}"))?;
        let notional = price * qty;
        total_trades += 1;
        total_volume += qty;
        if buyer_is_maker {
            total_sell_notional += notional;
        } else {
            total_buy_notional += notional;
        }
        if notional >= 100_000.0 {
            large_100k += 1;
        }
        if notional >= 500_000.0 {
            large_500k += 1;
        }
        if notional >= 1_000_000.0 {
            large_1m += 1;
        }
        let rec = BigTradeRecord {
            agg_trade_id: agg_id,
            ts_ns: ts_ns.to_string(),
            exch_ts_ns: exch_ts_ns.to_string(),
            price,
            qty,
            notional_usdt: notional,
            buyer_is_maker,
            source,
        };
        if notional >= min_big_notional_usdt && big_trades.len() < 4000 {
            big_trades.push(rec.clone());
        }
        if top_candidates.len() < 20 || notional > top_candidates.last().map(|r| r.notional_usdt).unwrap_or(0.0) {
            top_candidates.push(rec);
            top_candidates.sort_by(|a, b| b.notional_usdt.partial_cmp(&a.notional_usdt).unwrap_or(std::cmp::Ordering::Equal));
            if top_candidates.len() > 20 {
                top_candidates.truncate(20);
            }
        }
    }

    Ok(TradeAnalyticsResponse {
        status: if total_trades == 0 { "EMPTY".to_string() } else { "OK".to_string() },
        clock_mode: clock_mode.as_str().to_string(),
        market: norm_mkt,
        symbol: norm_sym,
        visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
        total_trades,
        total_volume,
        total_buy_notional,
        total_sell_notional,
        net_taker_notional: total_buy_notional - total_sell_notional,
        large_100k_count: large_100k,
        large_500k_count: large_500k,
        large_1m_count: large_1m,
        big_trades,
        top_trades: top_candidates,
    })
}

/// Queries observed liquidations (`forceOrder`) strictly <= visible_cutoff_ns, optionally filtered by symbol.
pub fn query_liquidations(
    db_path: &Path,
    market: &str,
    symbol: Option<&str>,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    clock_mode: ClockMode,
    visible_cutoff_ns: Option<i64>,
    limit: usize,
) -> Result<LiquidationsResponse, String> {
    let norm_mkt = normalize_market(market);
    let norm_sym = symbol
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty() && s != "ALL");
    if !matches!(check_index_schema(db_path)?, SchemaCheck::ValidV2) {
        return Ok(LiquidationsResponse {
            status: "EMPTY".to_string(),
            clock_mode: clock_mode.as_str().to_string(),
            market: norm_mkt,
            symbol: norm_sym,
            visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
            total_observed: 0,
            total_notional_usdt: 0.0,
            symbols_observed: vec![],
            records: vec![],
        });
    }
    let conn = Connection::open(db_path).map_err(|e| format!("open sqlite index: {e}"))?;
    let vis_col = clock_mode.ts_column();
    let eff_end = effective_upper_exclusive(end_ns, visible_cutoff_ns);
    let max_rows = limit.clamp(1, 500) as i64;

    let mut symbols_observed = Vec::new();
    {
        let mut s_stmt = conn
            .prepare(&format!(
                "SELECT DISTINCT symbol FROM liquidation_events
                 WHERE market = ?1
                   AND (?2 IS NULL OR {vis_col} >= ?2)
                   AND (?3 IS NULL OR {vis_col} < ?3)
                 ORDER BY symbol ASC"
            ))
            .map_err(|e| format!("liq symbols: {e}"))?;
        for s in s_stmt
            .query_map(params![norm_mkt, start_ns, eff_end], |r| r.get::<_, String>(0))
            .map_err(|e| e.to_string())?
            .flatten()
        {
            symbols_observed.push(s);
        }
    }

    let (total_obs, total_notional): (i64, f64) = conn
        .query_row(
            &format!(
                "SELECT COUNT(*), COALESCE(SUM(notional_usdt), 0.0) FROM liquidation_events
                 WHERE market = ?1
                   AND (?2 IS NULL OR symbol = ?2)
                   AND (?3 IS NULL OR {vis_col} >= ?3)
                   AND (?4 IS NULL OR {vis_col} < ?4)"
            ),
            params![norm_mkt, norm_sym, start_ns, eff_end],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(|e| format!("liq stats: {e}"))?;

    let mut stmt = conn
        .prepare(&format!(
            "SELECT market, symbol, ts_ns, exch_ts_ns, side, price, avg_price, orig_qty, filled_qty, notional_usdt, source
             FROM liquidation_events
             WHERE market = ?1
               AND (?2 IS NULL OR symbol = ?2)
               AND (?3 IS NULL OR {vis_col} >= ?3)
               AND (?4 IS NULL OR {vis_col} < ?4)
             ORDER BY notional_usdt DESC, ts_ns DESC
             LIMIT ?5"
        ))
        .map_err(|e| format!("liq query: {e}"))?;
    let rows = stmt
        .query_map(params![norm_mkt, norm_sym, start_ns, eff_end, max_rows], |r| {
            Ok(LiquidationRecord {
                market: r.get(0)?,
                symbol: r.get(1)?,
                ts_ns: r.get::<_, i64>(2)?.to_string(),
                exch_ts_ns: r.get::<_, i64>(3)?.to_string(),
                side: r.get(4)?,
                price: r.get(5)?,
                avg_price: r.get(6)?,
                orig_qty: r.get(7)?,
                filled_qty: r.get(8)?,
                notional_usdt: r.get(9)?,
                source: r.get(10)?,
            })
        })
        .map_err(|e| format!("run liq query: {e}"))?;

    let mut records = Vec::new();
    for r in rows {
        records.push(r.map_err(|e| format!("read liq: {e}"))?);
    }

    Ok(LiquidationsResponse {
        status: if total_obs == 0 { "EMPTY".to_string() } else { "OK".to_string() },
        clock_mode: clock_mode.as_str().to_string(),
        market: norm_mkt,
        symbol: norm_sym,
        visible_cutoff_ns: visible_cutoff_ns.map(|v| v.to_string()),
        total_observed: total_obs as usize,
        total_notional_usdt: total_notional,
        symbols_observed,
        records,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimelineResponse {
    pub status: String,
    pub track: String,
    pub clock_mode: String,
    pub market: String,
    pub symbol: String,
    pub total_steps: usize,
    pub min_ts_ns: Option<String>,
    pub max_ts_ns: Option<String>,
    pub resolved_step_index: Option<usize>,
    pub resolved_ts_ns: Option<String>,
    pub gap_timestamps_ns: Vec<String>,
    pub sample_timestamps_ns: Vec<String>,
    pub query_ms: f64,
}

/// Fast timeline index/timestamp locator (M-WB2 2.6): avoids fetching 100,000 L2 frames to JS
/// just to build a replay slider. Supports `trade_klines`, `l2_orderbook`, and `quote_mid`.
#[allow(clippy::too_many_arguments)]
pub fn query_timeline(
    db_path: &Path,
    market: &str,
    symbol: &str,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    clock_mode: ClockMode,
    track: &str,
    step_index: Option<usize>,
    target_ts_ns: Option<i64>,
    max_samples: usize,
) -> Result<TimelineResponse, String> {
    let t0 = Instant::now();
    let norm_mkt = normalize_market(market);
    let norm_sym = symbol.trim().to_ascii_uppercase();
    let norm_track = match track.trim().to_ascii_lowercase().as_str() {
        "l2" | "l2_orderbook" | "orderbook" => "l2_orderbook",
        "quote" | "quote_mid" | "bbo" => "quote_mid",
        _ => "trade_klines",
    };

    if !matches!(check_index_schema(db_path)?, SchemaCheck::ValidV2) {
        return Ok(TimelineResponse {
            status: "EMPTY".to_string(),
            track: norm_track.to_string(),
            clock_mode: clock_mode.as_str().to_string(),
            market: norm_mkt,
            symbol: norm_sym,
            total_steps: 0,
            min_ts_ns: None,
            max_ts_ns: None,
            resolved_step_index: None,
            resolved_ts_ns: None,
            gap_timestamps_ns: vec![],
            sample_timestamps_ns: vec![],
            query_ms: t0.elapsed().as_secs_f64() * 1000.0,
        });
    }

    let conn = Connection::open(db_path).map_err(|e| format!("open sqlite index: {e}"))?;
    let ts_col = clock_mode.ts_column();
    let table = match norm_track {
        "l2_orderbook" => "orderbook_frames",
        "quote_mid" => "quote_events",
        _ => "trade_events",
    };

    let count_sql = format!(
        "SELECT COUNT(*), MIN({ts_col}), MAX({ts_col}) FROM {table}
         WHERE market = ?1 AND symbol = ?2
           AND {ts_col} IS NOT NULL
           AND (?3 IS NULL OR {ts_col} >= ?3)
           AND (?4 IS NULL OR {ts_col} < ?4)"
    );
    let (total_i64, min_ts, max_ts): (i64, Option<i64>, Option<i64>) = conn
        .query_row(&count_sql, params![norm_mkt, norm_sym, start_ns, end_ns], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .map_err(|e| format!("timeline count: {e}"))?;
    let total_steps = total_i64.max(0) as usize;

    if total_steps == 0 {
        return Ok(TimelineResponse {
            status: "EMPTY".to_string(),
            track: norm_track.to_string(),
            clock_mode: clock_mode.as_str().to_string(),
            market: norm_mkt,
            symbol: norm_sym,
            total_steps: 0,
            min_ts_ns: None,
            max_ts_ns: None,
            resolved_step_index: None,
            resolved_ts_ns: None,
            gap_timestamps_ns: vec![],
            sample_timestamps_ns: vec![],
            query_ms: t0.elapsed().as_secs_f64() * 1000.0,
        });
    }

    let mut resolved_idx: Option<usize> = None;
    let mut resolved_ts: Option<i64> = None;

    if let Some(target) = target_ts_ns {
        let idx_sql = format!(
            "SELECT COUNT(*) FROM {table}
             WHERE market = ?1 AND symbol = ?2
               AND {ts_col} IS NOT NULL
               AND (?3 IS NULL OR {ts_col} >= ?3)
               AND (?4 IS NULL OR {ts_col} < ?4)
               AND {ts_col} <= ?5"
        );
        let cnt_le: i64 = conn
            .query_row(
                &idx_sql,
                params![norm_mkt, norm_sym, start_ns, end_ns, target],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let idx = if cnt_le <= 0 {
            0usize
        } else {
            (cnt_le as usize - 1).min(total_steps - 1)
        };
        resolved_idx = Some(idx);
        let at_sql = format!(
            "SELECT {ts_col} FROM {table}
             WHERE market = ?1 AND symbol = ?2
               AND {ts_col} IS NOT NULL
               AND (?3 IS NULL OR {ts_col} >= ?3)
               AND (?4 IS NULL OR {ts_col} < ?4)
             ORDER BY {ts_col} ASC
             LIMIT 1 OFFSET ?5"
        );
        resolved_ts = conn
            .query_row(
                &at_sql,
                params![norm_mkt, norm_sym, start_ns, end_ns, idx as i64],
                |r| r.get(0),
            )
            .ok();
    } else if let Some(idx_req) = step_index {
        let idx = idx_req.min(total_steps - 1);
        resolved_idx = Some(idx);
        let at_sql = format!(
            "SELECT {ts_col} FROM {table}
             WHERE market = ?1 AND symbol = ?2
               AND {ts_col} IS NOT NULL
               AND (?3 IS NULL OR {ts_col} >= ?3)
               AND (?4 IS NULL OR {ts_col} < ?4)
             ORDER BY {ts_col} ASC
             LIMIT 1 OFFSET ?5"
        );
        resolved_ts = conn
            .query_row(
                &at_sql,
                params![norm_mkt, norm_sym, start_ns, end_ns, idx as i64],
                |r| r.get(0),
            )
            .ok();
    }

    // Sample evenly spaced timestamps (<= max_samples) for smooth slider scrubbing & coverage cues.
    let sample_cap = max_samples.clamp(2, 600);
    let mut sample_timestamps_ns = Vec::new();
    let stride = (total_steps / sample_cap).max(1);
    let mut offset = 0usize;
    let at_sql = format!(
        "SELECT {ts_col} FROM {table}
         WHERE market = ?1 AND symbol = ?2
           AND {ts_col} IS NOT NULL
           AND (?3 IS NULL OR {ts_col} >= ?3)
           AND (?4 IS NULL OR {ts_col} < ?4)
         ORDER BY {ts_col} ASC
         LIMIT 1 OFFSET ?5"
    );
    if let Ok(mut stmt) = conn.prepare(&at_sql) {
        while offset < total_steps && sample_timestamps_ns.len() < sample_cap {
            if let Ok(ts) = stmt.query_row(
                params![norm_mkt, norm_sym, start_ns, end_ns, offset as i64],
                |r| r.get::<_, i64>(0),
            ) {
                sample_timestamps_ns.push(ts.to_string());
            }
            offset = offset.saturating_add(stride);
        }
        if let Some(mx) = max_ts {
            let mx_s = mx.to_string();
            if sample_timestamps_ns.last().map(|s| s.as_str()) != Some(mx_s.as_str()) {
                sample_timestamps_ns.push(mx_s);
            }
        }
    }

    // Collect up to 200 degraded/gap timestamps (health != 1) for quick "Jump to Next Gap"
    let gap_sql = format!(
        "SELECT {ts_col} FROM {table}
         WHERE market = ?1 AND symbol = ?2
           AND {ts_col} IS NOT NULL
           AND health != 1
           AND (?3 IS NULL OR {ts_col} >= ?3)
           AND (?4 IS NULL OR {ts_col} < ?4)
         ORDER BY {ts_col} ASC
         LIMIT 200"
    );
    let mut gap_timestamps_ns = Vec::new();
    if let Ok(mut stmt) = conn.prepare(&gap_sql) {
        if let Ok(rows) = stmt.query_map(params![norm_mkt, norm_sym, start_ns, end_ns], |r| {
            r.get::<_, i64>(0)
        }) {
            for r in rows.flatten() {
                gap_timestamps_ns.push(r.to_string());
            }
        }
    }

    Ok(TimelineResponse {
        status: "OK".to_string(),
        track: norm_track.to_string(),
        clock_mode: clock_mode.as_str().to_string(),
        market: norm_mkt,
        symbol: norm_sym,
        total_steps,
        min_ts_ns: min_ts.map(|v| v.to_string()),
        max_ts_ns: max_ts.map(|v| v.to_string()),
        resolved_step_index: resolved_idx,
        resolved_ts_ns: resolved_ts.map(|v| v.to_string()),
        gap_timestamps_ns,
        sample_timestamps_ns,
        query_ms: t0.elapsed().as_secs_f64() * 1000.0,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SymbolSpecResponse {
    pub market: String,
    pub symbol: String,
    pub tick_size: String,
    pub step_size: String,
    pub price_precision: u32,
    pub qty_precision: u32,
    pub source: String, // "known_exchange_spec" | "inferred_from_data" | "default"
}

fn decimal_places(val: f64) -> u32 {
    if !val.is_finite() || val == 0.0 {
        return 0;
    }
    let s = format!("{val:.8}");
    let trimmed = s.trim_end_matches('0');
    if let Some((_, frac)) = trimmed.split_once('.') {
        frac.len() as u32
    } else {
        0
    }
}

/// Resolves tick/step precision for price and quantity formatting (M-WB2 2.8 / C15).
pub fn get_symbol_spec(db_path: &Path, market: &str, symbol: &str) -> SymbolSpecResponse {
    let norm_mkt = normalize_market(market);
    let norm_sym = symbol.trim().to_ascii_uppercase();

    // Known canonical Binance Spot / USD-M precision table for primary symbols.
    let known: Option<(&str, &str, u32, u32)> = match (norm_mkt.as_str(), norm_sym.as_str()) {
        ("USD_M", "BTCUSDT") => Some(("0.1", "0.001", 1, 3)),
        ("SPOT", "BTCUSDT") => Some(("0.01", "0.00001", 2, 5)),
        ("USD_M", "ETHUSDT") => Some(("0.01", "0.001", 2, 3)),
        ("SPOT", "ETHUSDT") => Some(("0.01", "0.0001", 2, 4)),
        ("USD_M", "SOLUSDT") => Some(("0.01", "0.01", 2, 2)),
        ("SPOT", "SOLUSDT") => Some(("0.01", "0.001", 2, 3)),
        ("USD_M", "BNBUSDT") => Some(("0.01", "0.01", 2, 2)),
        ("SPOT", "BNBUSDT") => Some(("0.01", "0.001", 2, 3)),
        ("USD_M", "XRPUSDT") => Some(("0.0001", "0.1", 4, 1)),
        ("SPOT", "XRPUSDT") => Some(("0.0001", "1", 4, 0)),
        (_, "DOGEUSDT") => Some(("0.00001", "1", 5, 0)),
        (_, "PEPEUSDT") | (_, "1000PEPEUSDT") => Some(("0.00000001", "1", 8, 0)),
        _ => None,
    };

    if let Some((tick, step, p_prec, q_prec)) = known {
        return SymbolSpecResponse {
            market: norm_mkt,
            symbol: norm_sym,
            tick_size: tick.to_string(),
            step_size: step.to_string(),
            price_precision: p_prec,
            qty_precision: q_prec,
            source: "known_exchange_spec".to_string(),
        };
    }

    // Fallback: infer precision from up to 300 real trade rows in SQLite index.
    if matches!(check_index_schema(db_path), Ok(SchemaCheck::ValidV2)) {
        if let Ok(conn) = Connection::open(db_path) {
            if let Ok(mut stmt) = conn.prepare(
                "SELECT price, qty FROM trade_events WHERE market = ?1 AND symbol = ?2 LIMIT 300",
            ) {
                let mut max_p = 0u32;
                let mut max_q = 0u32;
                let mut seen = 0usize;
                if let Ok(rows) = stmt.query_map(params![norm_mkt, norm_sym], |r| {
                    Ok((r.get::<_, f64>(0)?, r.get::<_, f64>(1)?))
                }) {
                    for (px, q) in rows.flatten() {
                        max_p = max_p.max(decimal_places(px));
                        max_q = max_q.max(decimal_places(q));
                        seen += 1;
                    }
                }
                if seen > 0 {
                    let p_prec = max_p.clamp(1, 8);
                    let q_prec = max_q.min(6);
                    let tick = format!("{:.*}", p_prec as usize, 10f64.powi(-(p_prec as i32)));
                    let step = if q_prec == 0 {
                        "1".to_string()
                    } else {
                        format!("{:.*}", q_prec as usize, 10f64.powi(-(q_prec as i32)))
                    };
                    return SymbolSpecResponse {
                        market: norm_mkt,
                        symbol: norm_sym,
                        tick_size: tick,
                        step_size: step,
                        price_precision: p_prec,
                        qty_precision: q_prec,
                        source: "inferred_from_data".to_string(),
                    };
                }
            }
        }
    }

    SymbolSpecResponse {
        market: norm_mkt,
        symbol: norm_sym,
        tick_size: "0.01".to_string(),
        step_size: "0.001".to_string(),
        price_precision: 2,
        qty_precision: 3,
        source: "default".to_string(),
    }
}
