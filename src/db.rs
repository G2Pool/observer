use crate::api::{
    BlockCounts, BlockEffort, Diagnostics, Forfeitures, ShareCounts, TelemetryHour,
    TelemetrySample, NANOGRIN,
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Params, Row, Transaction};
use serde::Serialize;
use std::{collections::HashSet, path::Path, time::Duration};

pub const RECENT: u32 = 50;
pub(crate) const MATURITY_RECHECK: u64 = 1_440;
const HOUR: i64 = 3_600;
const DAY: i64 = 24 * HOUR;
const BUCKET: i64 = 300;

#[derive(Clone, Debug, Serialize)]
pub struct Share {
    pub work_id: String,
    pub height: u64,
    pub parent_id: Option<String>,
    pub uncles: Vec<String>,
    pub anchor_height: u64,
    pub anchor_hash: String,
    pub timestamp: i64,
    pub share_difficulty: u64,
    pub grin_difficulty: u64,
    pub account: String,
    pub is_block: bool,
    pub is_main: bool,
    pub fees: Option<u64>,
    pub finder_value: u64,
    #[serde(skip)]
    pub segment: RoundSegment,
}

// Work after the previous block candidate, up to and including this share.
#[derive(Clone, Debug, Default)]
pub struct RoundSegment {
    pub prev_block_id: Option<String>,
    pub work: f64,
    pub ratio: Option<f64>,
    // Missing work invalidates the raw total as well as the ratio.
    pub complete: bool,
}

impl RoundSegment {
    pub fn add_share(&mut self, work: u64, grin_difficulty: u64) {
        self.work += work as f64;
        self.ratio = self
            .ratio
            .filter(|_| grin_difficulty != 0)
            .map(|ratio| ratio + work as f64 / grin_difficulty as f64);
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Block {
    pub work_id: String,
    pub grin_height: u64,
    pub grin_hash: String,
    pub finder_account: String,
    pub effort_pct: Option<f64>,
    pub total_reward: Option<u64>,
    pub fees: Option<u64>,
    pub winners_count: Option<u32>,
    pub timestamp: i64,
    pub status: BlockStatus,
    pub confirmations: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum BlockStatus {
    Pending,
    Confirmed,
    Orphaned,
}

impl BlockStatus {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Confirmed => "confirmed",
            Self::Orphaned => "orphaned",
        }
    }
}

pub fn canonical_status(
    head_height: Option<u64>,
    height: u64,
    hash: &str,
    canonical_hash: Option<&str>,
) -> BlockStatus {
    match head_height
        .filter(|head| height <= *head)
        .zip(canonical_hash)
    {
        Some((_, canonical)) if hash == canonical => BlockStatus::Confirmed,
        Some(_) => BlockStatus::Orphaned,
        None => BlockStatus::Pending,
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Payout {
    pub work_id: String,
    pub row_index: u32,
    pub account: String,
    pub payable: u64,
    pub forfeited: u64,
    pub verdict_code: u8,
    pub verdict_reason: String,
}

#[derive(Serialize)]
pub struct BlockDetail {
    #[serde(flatten)]
    pub block: Block,
    pub payouts: Vec<Payout>,
}

#[derive(Serialize)]
pub struct MinerPayout {
    #[serde(flatten)]
    pub payout: Payout,
    pub grin_height: u64,
    pub timestamp: i64,
    pub status: BlockStatus,
}

#[derive(Default, Serialize)]
pub struct MinerHistory {
    pub shares: Vec<Share>,
    pub payouts: Vec<MinerPayout>,
    pub forfeitures: Vec<MinerPayout>,
}

#[derive(Clone, Default, Serialize)]
pub struct Effort {
    pub avg_10_pct: Option<f64>,
    pub avg_50_pct: Option<f64>,
    pub avg_all_pct: Option<f64>,
    pub current_work: Option<f64>,
    pub current_pct: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum BlockId {
    Hash(String),
    Height(u64),
}

#[derive(Default)]
pub struct Archive {
    pub pool_id: Option<String>,
    pub pool_name: String,
    pub network: String,
    pub native_head_height: Option<u64>,
    pub native_head_hash: Option<String>,
    pub last_poll_at: Option<i64>,
}

const SHARE_COLUMNS: &str = "work_id, height, parent_id, uncles_json, anchor_height, anchor_hash,
    timestamp, share_difficulty, grin_difficulty, account, is_block, is_main, fees, finder_value,
    prev_block_id, round_work, round_ratio, round_complete";
const BLOCK_COLUMNS: &str = "work_id, grin_height, grin_hash, finder_account, effort_pct,
    total_reward, fees, winners_count, timestamp, status,
    (SELECT native_head_height FROM archive WHERE singleton = 1)";
const BLOCK_STATUS_ORDER: &str =
    "CASE status WHEN 'confirmed' THEN 0 WHEN 'pending' THEN 1 WHEN 'orphaned' THEN 2 END";
const PAYOUT_COLUMNS: &str = "p.work_id, p.row_index, p.account, p.payable, p.forfeited,
    p.verdict_code, p.verdict_reason";

pub fn open(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.execute_batch(
        "BEGIN;
        CREATE TABLE IF NOT EXISTS shares (
            work_id TEXT PRIMARY KEY,
            height INTEGER NOT NULL CHECK (height >= 0),
            parent_id TEXT,
            uncles_json TEXT NOT NULL,
            anchor_height INTEGER NOT NULL CHECK (anchor_height >= 0),
            anchor_hash TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            share_difficulty INTEGER NOT NULL,
            grin_difficulty INTEGER NOT NULL,
            account TEXT NOT NULL,
            is_block INTEGER NOT NULL CHECK (is_block IN (0, 1)),
            is_main INTEGER NOT NULL CHECK (is_main IN (0, 1)),
            fees INTEGER CHECK (fees >= 0),
            finder_value INTEGER NOT NULL CHECK (finder_value >= 0),
            prev_block_id TEXT,
            round_work REAL NOT NULL CHECK (round_work >= 0),
            round_ratio REAL CHECK (round_ratio >= 0),
            round_complete INTEGER NOT NULL CHECK (round_complete IN (0, 1))
        ) STRICT;
        CREATE INDEX IF NOT EXISTS shares_main_height ON shares(is_main, height DESC);
        CREATE INDEX IF NOT EXISTS shares_side_time ON shares(timestamp DESC, work_id) WHERE is_main = 0;
        CREATE INDEX IF NOT EXISTS shares_account_time ON shares(account, timestamp DESC);
        CREATE INDEX IF NOT EXISTS shares_block_prev ON shares(prev_block_id) WHERE is_block = 1;
        CREATE INDEX IF NOT EXISTS shares_time_main ON shares(timestamp DESC, is_main);
        CREATE TABLE IF NOT EXISTS blocks (
            work_id TEXT PRIMARY KEY,
            grin_height INTEGER NOT NULL CHECK (grin_height >= 0),
            grin_hash TEXT NOT NULL,
            finder_account TEXT NOT NULL,
            effort_pct REAL CHECK (effort_pct >= 0),
            total_reward INTEGER CHECK (total_reward >= 0),
            fees INTEGER CHECK (fees >= 0),
            winners_count INTEGER CHECK (winners_count BETWEEN 0 AND 4294967295),
            timestamp INTEGER NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('pending', 'confirmed', 'orphaned')),
            payout_checked_at INTEGER NOT NULL DEFAULT 0,
            FOREIGN KEY (work_id) REFERENCES shares(work_id)
        ) STRICT;
        CREATE INDEX IF NOT EXISTS blocks_height ON blocks(grin_height DESC);
        CREATE INDEX IF NOT EXISTS blocks_hash ON blocks(grin_hash);
        CREATE INDEX IF NOT EXISTS blocks_status_height ON blocks(status, grin_height DESC);
        CREATE INDEX IF NOT EXISTS blocks_time ON blocks(timestamp DESC);
        CREATE INDEX IF NOT EXISTS blocks_pending ON blocks(payout_checked_at, grin_height DESC) WHERE winners_count IS NULL;
        CREATE TABLE IF NOT EXISTS payouts (
            work_id TEXT NOT NULL,
            row_index INTEGER NOT NULL CHECK (row_index BETWEEN 0 AND 4294967295),
            account TEXT NOT NULL,
            payable INTEGER NOT NULL CHECK (payable >= 0),
            forfeited INTEGER NOT NULL CHECK (forfeited >= 0),
            verdict_code INTEGER NOT NULL CHECK (verdict_code BETWEEN 0 AND 255),
            verdict_reason TEXT NOT NULL,
            PRIMARY KEY (work_id, row_index),
            FOREIGN KEY (work_id) REFERENCES blocks(work_id)
        ) STRICT;
        CREATE INDEX IF NOT EXISTS payouts_account ON payouts(account);
        CREATE TABLE IF NOT EXISTS archive (
            singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
            pool_id TEXT NOT NULL,
            pool_name TEXT NOT NULL DEFAULT '',
            network TEXT NOT NULL DEFAULT '',
            native_head_height INTEGER CHECK (native_head_height IS NULL OR native_head_height >= 0),
            native_head_hash TEXT,
            last_poll_at INTEGER
        ) STRICT;
        CREATE TABLE IF NOT EXISTS telemetry (
            bucket INTEGER PRIMARY KEY CHECK (bucket >= 0 AND bucket % 300 = 0),
            timestamp INTEGER NOT NULL,
            pool_gps REAL,
            grin_gps REAL,
            share_difficulty INTEGER,
            uncle_rate_pct REAL,
            avg_share_interval_secs REAL,
            active_miners INTEGER CHECK (active_miners IS NULL OR active_miners >= 0),
            pool_peers INTEGER NOT NULL CHECK (pool_peers >= 0),
            native_peers INTEGER NOT NULL CHECK (native_peers >= 0),
            anchor_lag INTEGER,
            window_forfeitures INTEGER CHECK (window_forfeitures IS NULL OR window_forfeitures >= 0)
        ) STRICT;
        PRAGMA user_version = 1;
        COMMIT;",
    )?;
    Ok(conn)
}

pub fn checkpoint(conn: &Connection) -> rusqlite::Result<()> {
    let (busy, log_frames, checkpointed): (i32, i32, i32) =
        conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
    if busy != 0 {
        log::warn!("archive WAL checkpoint busy ({checkpointed}/{log_frames} frames checkpointed)");
    }
    Ok(())
}

pub fn reader(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    Ok(conn)
}

pub fn archive_metadata(conn: &Connection) -> rusqlite::Result<Archive> {
    conn.query_row(
        "SELECT pool_id, pool_name, network, native_head_height, native_head_hash, last_poll_at
         FROM archive WHERE singleton = 1",
        [],
        |row| {
            Ok(Archive {
                pool_id: Some(row.get(0)?),
                pool_name: row.get(1)?,
                network: row.get(2)?,
                native_head_height: optional_unsigned(row, 3)?,
                native_head_hash: row.get(4)?,
                last_poll_at: row.get(5)?,
            })
        },
    )
    .optional()
    .map(Option::unwrap_or_default)
}

pub fn bind_pool(conn: &Connection, pool_id: &str) -> rusqlite::Result<bool> {
    conn.execute(
        "INSERT INTO archive (singleton, pool_id) VALUES (1, ?1) ON CONFLICT(singleton) DO NOTHING",
        [pool_id],
    )?;
    conn.query_row(
        "SELECT pool_id = ?1 FROM archive WHERE singleton = 1",
        [pool_id],
        |r| r.get(0),
    )
}

pub fn telemetry_bucket(timestamp: i64) -> i64 {
    timestamp.max(0).div_euclid(BUCKET) * BUCKET
}

pub fn record_poll(
    conn: &mut Connection,
    pool_name: &str,
    network: &str,
    sample: &TelemetrySample,
    archive_changed: bool,
) -> rusqlite::Result<bool> {
    let bucket = telemetry_bucket(sample.timestamp);
    let (metadata_changed, sampled): (bool, bool) = conn
        .prepare_cached(
            "SELECT pool_name != ?1 OR network != ?2,
             EXISTS (SELECT 1 FROM telemetry WHERE bucket = ?3)
             FROM archive WHERE singleton = 1",
        )?
        .query_row(params![pool_name, network, bucket], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    if !archive_changed && !metadata_changed && sampled {
        return Ok(false);
    }

    let tx = conn.transaction()?;
    let mut inserted = false;
    if !sampled {
        inserted = tx.execute(
            "INSERT INTO telemetry (bucket, timestamp, pool_gps, grin_gps, share_difficulty,
             uncle_rate_pct, avg_share_interval_secs, active_miners, pool_peers, native_peers,
             anchor_lag, window_forfeitures) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
             ON CONFLICT(bucket) DO NOTHING",
            params![
                bucket, sample.timestamp, sample.pool_gps, sample.grin_gps,
                sample.share_difficulty.map(u64::cast_signed), sample.uncle_rate_pct,
                sample.avg_share_interval_secs, sample.active_miners.map(sql_integer).transpose()?,
                sql_integer(sample.pool_peers)?, sql_integer(sample.native_peers)?, sample.anchor_lag,
                sample.window_forfeitures.map(sql_integer).transpose()?,
            ],
        )? != 0;
        if inserted {
            tx.execute(
                "DELETE FROM telemetry WHERE bucket < ?1",
                [bucket - 30 * DAY],
            )?;
        }
    }
    if archive_changed || metadata_changed || inserted {
        tx.execute(
            "UPDATE archive SET pool_name = ?1, network = ?2, last_poll_at = ?3 WHERE singleton = 1",
            params![pool_name, network, sample.timestamp],
        )?;
    }
    tx.commit()?;
    Ok(inserted)
}

fn collect<T>(
    conn: &Connection,
    sql: &str,
    params: impl Params,
    map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<Vec<T>> {
    conn.prepare_cached(sql)?.query_map(params, map)?.collect()
}

fn as_unsigned(column: usize, value: i64) -> rusqlite::Result<u64> {
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
}

fn unsigned(row: &Row<'_>, column: usize) -> rusqlite::Result<u64> {
    as_unsigned(column, row.get(column)?)
}

fn optional_unsigned(row: &Row<'_>, column: usize) -> rusqlite::Result<Option<u64>> {
    row.get::<_, Option<i64>>(column)?
        .map(|value| as_unsigned(column, value))
        .transpose()
}

fn sql_integer(value: u64) -> rusqlite::Result<i64> {
    i64::try_from(value).map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

fn share_counts(main: u64, side: u64) -> ShareCounts {
    ShareCounts {
        main,
        side,
        side_rate_pct: percentage(side, main + side),
    }
}

fn block_counts(row: &Row<'_>) -> rusqlite::Result<BlockCounts> {
    let confirmed = unsigned(row, 0)?;
    let orphaned = unsigned(row, 2)?;
    Ok(BlockCounts {
        confirmed,
        pending: unsigned(row, 1)?,
        orphaned,
        orphan_rate_pct: percentage(orphaned, confirmed + orphaned),
    })
}

fn percentage(value: u64, total: u64) -> f64 {
    if total == 0 {
        0.0
    } else {
        value as f64 / total as f64 * 100.0
    }
}

pub fn populate_diagnostics(
    conn: &Connection,
    diagnostics: &mut Diagnostics,
) -> rusqlite::Result<()> {
    let (total, side) = conn.query_row(
        "SELECT (SELECT COUNT(*) FROM shares), (SELECT COUNT(*) FROM shares WHERE is_main = 0)",
        [],
        |row| Ok((unsigned(row, 0)?, unsigned(row, 1)?)),
    )?;
    diagnostics.shares_all = share_counts(total - side, side);
    (diagnostics.blocks_all, diagnostics.total_confirmed_reward_grin) = conn.query_row(
        "SELECT COUNT(*) FILTER (WHERE status = 'confirmed'), COUNT(*) FILTER (WHERE status = 'pending'),
         COUNT(*) FILTER (WHERE status = 'orphaned'), TOTAL(total_reward) FILTER (WHERE status = 'confirmed')
         FROM blocks",
        [],
        |row| Ok((block_counts(row)?, row.get::<_, f64>(3)? / NANOGRIN)),
    )?;
    diagnostics.missing_payouts_count = conn.query_row(
        "SELECT COUNT(*) FROM blocks WHERE winners_count IS NULL",
        [],
        |row| unsigned(row, 0),
    )?;
    let mut efforts = collect(
        conn,
        "SELECT grin_height, work_id, effort_pct FROM blocks WHERE status = 'confirmed'
         ORDER BY grin_height DESC, work_id DESC LIMIT 30",
        [],
        |row| {
            Ok(BlockEffort {
                grin_height: unsigned(row, 0)?,
                work_id: row.get(1)?,
                effort_pct: row.get(2)?,
            })
        },
    )?;
    efforts.reverse();
    diagnostics.block_efforts = efforts;

    let reference = match diagnostics.last_poll_at {
        Some(timestamp) => Some(timestamp),
        None => conn.query_row("SELECT MAX(timestamp) FROM shares", [], |row| row.get(0))?,
    };
    if let Some(reference) = reference {
        populate_diagnostic_windows(conn, diagnostics, reference)?;
    }
    Ok(())
}

fn populate_diagnostic_windows(
    conn: &Connection,
    diagnostics: &mut Diagnostics,
    reference: i64,
) -> rusqlite::Result<()> {
    let mut share_window = conn.prepare_cached(
        "SELECT COUNT(*) FILTER (WHERE is_main = 1), COUNT(*) FILTER (WHERE is_main = 0)
         FROM shares WHERE timestamp BETWEEN ?1 AND ?2",
    )?;
    let mut read_shares = |span: i64| {
        share_window.query_row(params![reference.saturating_sub(span), reference], |row| {
            Ok(share_counts(unsigned(row, 0)?, unsigned(row, 1)?))
        })
    };
    diagnostics.shares_1h = read_shares(HOUR)?;
    diagnostics.shares_24h = read_shares(DAY)?;

    let day = params![reference.saturating_sub(DAY), reference];
    diagnostics.blocks_24h = conn.query_row(
        "SELECT COUNT(*) FILTER (WHERE status = 'confirmed'), COUNT(*) FILTER (WHERE status = 'pending'),
         COUNT(*) FILTER (WHERE status = 'orphaned') FROM blocks WHERE timestamp BETWEEN ?1 AND ?2",
        day,
        block_counts,
    )?;
    diagnostics.forfeitures_24h = conn.query_row(
        "SELECT COUNT(*), TOTAL(p.forfeited) FROM blocks b JOIN payouts p USING (work_id)
         WHERE b.timestamp BETWEEN ?1 AND ?2 AND p.forfeited > 0",
        day,
        |row| {
            Ok(Forfeitures {
                rows: unsigned(row, 0)?,
                total_forfeited_grin: row.get::<_, f64>(1)? / NANOGRIN,
            })
        },
    )?;

    let bucket = telemetry_bucket(reference);
    diagnostics.telemetry_24h = collect(
        conn,
        "SELECT bucket, timestamp, pool_gps, grin_gps, share_difficulty, uncle_rate_pct,
         avg_share_interval_secs, active_miners, pool_peers, native_peers, anchor_lag, window_forfeitures
         FROM telemetry WHERE bucket BETWEEN ?1 AND ?2 AND timestamp <= ?3 ORDER BY bucket",
        params![bucket.saturating_sub(DAY - BUCKET), bucket, reference],
        |row| {
            Ok(TelemetrySample {
                bucket: row.get(0)?,
                timestamp: row.get(1)?,
                pool_gps: row.get(2)?,
                grin_gps: row.get(3)?,
                share_difficulty: row.get::<_, Option<i64>>(4)?.map(i64::cast_unsigned),
                uncle_rate_pct: row.get(5)?,
                avg_share_interval_secs: row.get(6)?,
                active_miners: optional_unsigned(row, 7)?,
                pool_peers: unsigned(row, 8)?,
                native_peers: unsigned(row, 9)?,
                anchor_lag: row.get(10)?,
                window_forfeitures: optional_unsigned(row, 11)?,
            })
        },
    )?;
    let hour = (reference / HOUR) * HOUR;
    diagnostics.telemetry_7d = collect(
        conn,
        // Convert SQLite's signed representation before averaging unsigned difficulties.
        "SELECT (bucket / 3600) * 3600 AS hour, AVG(pool_gps), MIN(pool_gps), MAX(pool_gps),
         COUNT(pool_gps), AVG(grin_gps),
         AVG(CASE WHEN share_difficulty < 0 THEN share_difficulty + 18446744073709551616.0
                  ELSE share_difficulty END), AVG(uncle_rate_pct), AVG(avg_share_interval_secs),
         AVG(active_miners), AVG(pool_peers), AVG(native_peers), AVG(anchor_lag),
         AVG(window_forfeitures), COUNT(*)
         FROM telemetry WHERE bucket BETWEEN ?1 AND ?2 AND timestamp <= ?3 GROUP BY hour ORDER BY hour",
        params![hour.saturating_sub(7 * DAY - HOUR), bucket, reference],
        |row| {
            Ok(TelemetryHour {
                hour: row.get(0)?,
                pool_gps: row.get(1)?,
                pool_gps_min: row.get(2)?,
                pool_gps_max: row.get(3)?,
                pool_gps_samples: unsigned(row, 4)?,
                grin_gps: row.get(5)?,
                share_difficulty: row.get(6)?,
                uncle_rate_pct: row.get(7)?,
                avg_share_interval_secs: row.get(8)?,
                active_miners: row.get(9)?,
                pool_peers: row.get(10)?,
                native_peers: row.get(11)?,
                anchor_lag: row.get(12)?,
                window_forfeitures: row.get(13)?,
                samples: unsigned(row, 14)?,
            })
        },
    )?;
    Ok(())
}

fn get_segment(row: &Row<'_>, column: usize) -> rusqlite::Result<RoundSegment> {
    Ok(RoundSegment {
        prev_block_id: row.get(column)?,
        work: row.get(column + 1)?,
        ratio: row.get(column + 2)?,
        complete: row.get(column + 3)?,
    })
}

fn get_share(row: &Row<'_>) -> rusqlite::Result<Share> {
    let uncles: String = row.get(3)?;
    Ok(Share {
        work_id: row.get(0)?,
        height: unsigned(row, 1)?,
        parent_id: row.get(2)?,
        uncles: serde_json::from_str(&uncles).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                3,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?,
        anchor_height: unsigned(row, 4)?,
        anchor_hash: row.get(5)?,
        timestamp: row.get(6)?,
        share_difficulty: row.get::<_, i64>(7)?.cast_unsigned(),
        grin_difficulty: row.get::<_, i64>(8)?.cast_unsigned(),
        account: row.get(9)?,
        is_block: row.get(10)?,
        is_main: row.get(11)?,
        fees: optional_unsigned(row, 12)?,
        finder_value: unsigned(row, 13)?,
        segment: get_segment(row, 14)?,
    })
}

fn get_status(row: &Row<'_>, column: usize) -> rusqlite::Result<BlockStatus> {
    match row.get_ref(column)?.as_str()? {
        "pending" => Ok(BlockStatus::Pending),
        "confirmed" => Ok(BlockStatus::Confirmed),
        "orphaned" => Ok(BlockStatus::Orphaned),
        _ => Err(rusqlite::Error::InvalidQuery),
    }
}

fn get_block(row: &Row<'_>) -> rusqlite::Result<Block> {
    let grin_height = unsigned(row, 1)?;
    let status = get_status(row, 9)?;
    let confirmations = if status == BlockStatus::Confirmed {
        optional_unsigned(row, 10)?
            .and_then(|height| height.checked_sub(grin_height))
            .map_or(0, |distance| distance + 1)
    } else {
        0
    };
    Ok(Block {
        work_id: row.get(0)?,
        grin_height,
        grin_hash: row.get(2)?,
        finder_account: row.get(3)?,
        effort_pct: row.get(4)?,
        total_reward: optional_unsigned(row, 5)?,
        fees: optional_unsigned(row, 6)?,
        winners_count: row.get(7)?,
        timestamp: row.get(8)?,
        status,
        confirmations,
    })
}

fn get_payout(row: &Row<'_>) -> rusqlite::Result<Payout> {
    Ok(Payout {
        work_id: row.get(0)?,
        row_index: row.get(1)?,
        account: row.get(2)?,
        payable: unsigned(row, 3)?,
        forfeited: unsigned(row, 4)?,
        verdict_code: row.get(5)?,
        verdict_reason: row.get(6)?,
    })
}

pub fn share(conn: &Connection, id: &str) -> rusqlite::Result<Option<Share>> {
    conn.prepare_cached(&format!(
        "SELECT {SHARE_COLUMNS} FROM shares WHERE work_id = ?1"
    ))?
    .query_row([id], get_share)
    .optional()
}

pub fn recent_shares(conn: &Connection, main: bool) -> rusqlite::Result<Vec<Share>> {
    let ordering = if main {
        "is_main = 1 ORDER BY height DESC, work_id"
    } else {
        "is_main = 0 ORDER BY timestamp DESC, work_id"
    };
    collect(
        conn,
        &format!("SELECT {SHARE_COLUMNS} FROM shares WHERE {ordering} LIMIT ?1"),
        [RECENT],
        get_share,
    )
}

pub fn recent_blocks(conn: &Connection) -> rusqlite::Result<Vec<Block>> {
    collect(
        conn,
        &format!("SELECT {BLOCK_COLUMNS} FROM blocks ORDER BY grin_height DESC, work_id LIMIT ?1"),
        [RECENT],
        get_block,
    )
}

pub fn block_heights_below(
    conn: &Connection,
    limit: u64,
    pending_only: bool,
) -> rusqlite::Result<Vec<u64>> {
    let filter = if pending_only {
        " AND status = 'pending'"
    } else {
        ""
    };
    collect(
        conn,
        &format!("SELECT DISTINCT grin_height FROM blocks WHERE grin_height < ?1{filter}"),
        [sql_integer(limit)?],
        |row| unsigned(row, 0),
    )
}

pub fn block(conn: &Connection, id: &BlockId) -> rusqlite::Result<Option<Block>> {
    match id {
        BlockId::Hash(id) => {
            let mut query = conn.prepare_cached(&format!(
                "SELECT {BLOCK_COLUMNS} FROM blocks WHERE work_id = ?1"
            ))?;
            if let Some(block) = query.query_row([id], get_block).optional()? {
                return Ok(Some(block));
            }
            conn.prepare_cached(&format!(
                "SELECT {BLOCK_COLUMNS} FROM blocks WHERE grin_hash = ?1
                ORDER BY {BLOCK_STATUS_ORDER}, work_id LIMIT 1"
            ))?
            .query_row([id], get_block)
            .optional()
        }
        BlockId::Height(height) => {
            let Ok(height) = i64::try_from(*height) else {
                return Ok(None);
            };
            conn.prepare_cached(&format!(
                "SELECT {BLOCK_COLUMNS} FROM blocks WHERE grin_height = ?1
                ORDER BY {BLOCK_STATUS_ORDER}, timestamp DESC, work_id LIMIT 1"
            ))?
            .query_row([height], get_block)
            .optional()
        }
    }
}

pub fn block_detail(conn: &Connection, id: &BlockId) -> rusqlite::Result<Option<BlockDetail>> {
    block(conn, id)?
        .map(|block| {
            let payouts = collect(
                conn,
                &format!("SELECT {PAYOUT_COLUMNS} FROM payouts p WHERE p.work_id = ?1 ORDER BY row_index"),
                [&block.work_id],
                get_payout,
            )?;
            Ok(BlockDetail { block, payouts })
        })
        .transpose()
}

pub fn miner(conn: &Connection, account: &str) -> rusqlite::Result<MinerHistory> {
    let shares = collect(
        conn,
        &format!(
            "SELECT {SHARE_COLUMNS} FROM shares WHERE account = ?1
            ORDER BY timestamp DESC, work_id LIMIT ?2"
        ),
        params![account, RECENT],
        get_share,
    )?;
    let payouts = |forfeited: bool| {
        let filter = if forfeited {
            " AND p.forfeited > 0"
        } else {
            ""
        };
        collect(
            conn,
            &format!(
                "SELECT {PAYOUT_COLUMNS}, b.grin_height, b.timestamp, b.status
                FROM payouts p JOIN blocks b USING(work_id) WHERE p.account = ?1{filter}
                ORDER BY b.grin_height DESC, p.work_id, p.row_index LIMIT ?2"
            ),
            params![account, RECENT],
            |row| {
                Ok(MinerPayout {
                    payout: get_payout(row)?,
                    grin_height: unsigned(row, 7)?,
                    timestamp: row.get(8)?,
                    status: get_status(row, 9)?,
                })
            },
        )
    };
    Ok(MinerHistory {
        shares,
        payouts: payouts(false)?,
        forfeitures: payouts(true)?,
    })
}

pub fn insert_share(tx: &Transaction<'_>, share: &Share) -> rusqlite::Result<()> {
    let uncles = serde_json::to_string(&share.uncles)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    // Difficulties can use the full u64 range. SQLite stores their raw
    // bits as signed integers, and all difficulty arithmetic happens in Rust.
    tx.prepare_cached(
        "INSERT INTO shares (work_id, height, parent_id, uncles_json, anchor_height, anchor_hash,
         timestamp, share_difficulty, grin_difficulty, account, is_block, is_main, fees, finder_value,
         prev_block_id, round_work, round_ratio, round_complete)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0, ?12, ?13, ?14, ?15, ?16, ?17)",
    )?.execute(params![
        share.work_id, sql_integer(share.height)?, share.parent_id, uncles, sql_integer(share.anchor_height)?, share.anchor_hash,
        share.timestamp, share.share_difficulty.cast_signed(), share.grin_difficulty.cast_signed(), share.account, share.is_block,
        share.fees.map(sql_integer).transpose()?, sql_integer(share.finder_value)?,
        share.segment.prev_block_id, share.segment.work, share.segment.ratio, share.segment.complete
    ])?;
    Ok(())
}

pub fn select_main(
    tx: &Transaction<'_>,
    common_height: Option<u64>,
    branch: &[String],
) -> rusqlite::Result<()> {
    match common_height {
        Some(height) => tx.execute(
            "UPDATE shares SET is_main = 0 WHERE is_main = 1 AND height > ?1",
            [sql_integer(height)?],
        )?,
        None => tx.execute("UPDATE shares SET is_main = 0 WHERE is_main = 1", [])?,
    };
    let mut select = tx.prepare_cached("UPDATE shares SET is_main = 1 WHERE work_id = ?1")?;
    for id in branch {
        select.execute([id])?;
    }
    Ok(())
}

pub fn insert_block(tx: &Transaction<'_>, block: &Block) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO blocks (work_id, grin_height, grin_hash, finder_account, effort_pct,
         total_reward, fees, winners_count, timestamp, status)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            block.work_id,
            sql_integer(block.grin_height)?,
            block.grin_hash,
            block.finder_account,
            block.effort_pct,
            block.total_reward.map(sql_integer).transpose()?,
            block.fees.map(sql_integer).transpose()?,
            block.winners_count,
            block.timestamp,
            block.status.as_str(),
        ],
    )?;
    Ok(())
}

pub fn record_payouts(
    tx: &Transaction<'_>,
    work_id: &str,
    fees: u64,
    total_reward: u64,
    winners: u32,
    payouts: &[Payout],
) -> rusqlite::Result<()> {
    let mut insert =
        tx.prepare_cached("INSERT INTO payouts VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)")?;
    for row in payouts {
        insert.execute(params![
            work_id,
            row.row_index,
            row.account,
            sql_integer(row.payable)?,
            sql_integer(row.forfeited)?,
            row.verdict_code,
            row.verdict_reason
        ])?;
    }
    tx.execute(
        "UPDATE shares SET fees = ?2 WHERE work_id = ?1 AND fees IS NULL",
        params![work_id, sql_integer(fees)?],
    )?;
    tx.execute(
        "UPDATE blocks SET fees = ?2, total_reward = ?3, winners_count = ?4 WHERE work_id = ?1",
        params![
            work_id,
            sql_integer(fees)?,
            sql_integer(total_reward)?,
            winners
        ],
    )?;
    Ok(())
}

pub fn pending_payout(conn: &Connection, low: u64, now: i64) -> rusqlite::Result<Option<String>> {
    conn.prepare_cached(
        "SELECT work_id FROM blocks WHERE winners_count IS NULL
         AND (payout_checked_at = 0 OR (grin_height >= ?1 AND payout_checked_at <= ?2))
         ORDER BY payout_checked_at, grin_height DESC LIMIT 1",
    )?
    .query_row(params![sql_integer(low)?, now - 30], |row| row.get(0))
    .optional()
}

pub fn defer_payouts(conn: &Connection, id: &str, now: i64) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE blocks SET payout_checked_at = ?2 WHERE work_id = ?1",
        params![id, now],
    )?;
    Ok(())
}

pub fn reconcile_blocks(
    tx: &Transaction<'_>,
    head_height: u64,
    head_hash: &str,
    reorg_from: u64,
    mut canonical_hash: impl FnMut(u64) -> Option<String>,
) -> rusqlite::Result<()> {
    let low = head_height.saturating_sub(MATURITY_RECHECK).min(reorg_from);
    let candidates = collect(
        tx,
        "SELECT work_id, grin_height, grin_hash, status
         FROM blocks WHERE grin_height >= ?1 OR status = 'pending' ORDER BY grin_height DESC",
        [sql_integer(low)?],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                unsigned(row, 1)?,
                row.get::<_, String>(2)?,
                get_status(row, 3)?,
            ))
        },
    )?;
    let mut canonical = None;
    let mut changed_boundaries = Vec::new();
    for (id, height, hash, previous) in candidates {
        let known_hash = if height <= head_height {
            if canonical
                .as_ref()
                .is_none_or(|(checked, _)| *checked != height)
            {
                canonical = Some((height, canonical_hash(height)));
            }
            canonical.as_ref().and_then(|(_, hash)| hash.as_deref())
        } else {
            None
        };
        // A verified common prefix remains canonical.
        let known_hash = known_hash.or_else(|| {
            (height < reorg_from && previous == BlockStatus::Confirmed).then_some(hash.as_str())
        });
        let status = canonical_status(Some(head_height), height, &hash, known_hash);
        if status != previous {
            tx.execute(
                "UPDATE blocks SET status = ?2 WHERE work_id = ?1",
                params![id, status.as_str()],
            )?;
        }
        if (status == BlockStatus::Confirmed) != (previous == BlockStatus::Confirmed) {
            changed_boundaries.push(id);
        }
    }
    refresh_block_efforts(tx, changed_boundaries)?;
    let updated = tx.execute(
        "UPDATE archive SET native_head_height = ?1, native_head_hash = ?2 WHERE singleton = 1",
        params![sql_integer(head_height)?, head_hash],
    )?;
    if updated == 0 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    Ok(())
}

fn refresh_block_efforts(
    tx: &Transaction<'_>,
    mut boundaries: Vec<String>,
) -> rusqlite::Result<()> {
    let mut queued: HashSet<_> = boundaries.iter().cloned().collect();
    let mut refreshed = HashSet::new();
    while let Some(id) = boundaries.pop() {
        let children = collect(
            tx,
            "SELECT b.work_id, b.status, s.prev_block_id, s.round_work, s.round_ratio, s.round_complete
             FROM shares s JOIN blocks b USING (work_id)
             WHERE s.is_block = 1 AND s.prev_block_id = ?1",
            [&id],
            |row| Ok((row.get::<_, String>(0)?, get_status(row, 1)?, get_segment(row, 2)?)),
        )?;
        for (child, status, segment) in children {
            if refreshed.insert(child.clone()) {
                tx.prepare_cached("UPDATE blocks SET effort_pct = ?2 WHERE work_id = ?1")?
                    .execute(params![child, block_effort(tx, &segment)?])?;
                // A confirmed block ends the influence of earlier boundaries.
                if status != BlockStatus::Confirmed && queued.insert(child.clone()) {
                    boundaries.push(child);
                }
            }
        }
    }
    Ok(())
}

fn round_effort(
    conn: &Connection,
    mut segment: RoundSegment,
) -> rusqlite::Result<Option<(f64, Option<f64>)>> {
    let mut visited = HashSet::new();
    let mut work = 0.0;
    let mut ratio = Some(0.0);
    loop {
        if !segment.complete {
            return Ok(None);
        }
        work += segment.work;
        ratio = ratio.zip(segment.ratio).map(|(sum, part)| sum + part);
        let Some(id) = segment.prev_block_id else {
            break;
        };
        if !visited.insert(id.clone()) {
            return Ok(None);
        }
        let previous = conn
            .prepare_cached(
                "SELECT b.status, s.prev_block_id, s.round_work, s.round_ratio, s.round_complete
             FROM shares s JOIN blocks b USING (work_id) WHERE s.work_id = ?1",
            )?
            .query_row([id], |row| Ok((get_status(row, 0)?, get_segment(row, 1)?)))
            .optional()?;
        match previous {
            Some((BlockStatus::Confirmed, _)) => break,
            Some((_, previous)) => segment = previous,
            None => return Ok(None),
        }
    }
    Ok(Some((work, ratio.map(|ratio| ratio * 100.0))))
}

pub fn block_effort(conn: &Connection, segment: &RoundSegment) -> rusqlite::Result<Option<f64>> {
    Ok(round_effort(conn, segment.clone())?.and_then(|(_, pct)| pct))
}

pub fn effort(conn: &Connection, tip: Option<&Share>) -> rusqlite::Result<Effort> {
    let averages = |limit| {
        conn.query_row(
            "SELECT AVG(effort_pct) FROM (SELECT effort_pct FROM blocks WHERE status = 'confirmed'
             ORDER BY grin_height DESC, work_id LIMIT ?1)",
            [limit],
            |row| row.get(0),
        )
    };
    let current = if let Some(tip) = tip {
        let confirmed = tip.is_block
            && conn.prepare_cached(
                "SELECT EXISTS (SELECT 1 FROM blocks WHERE work_id = ?1 AND status = 'confirmed')",
            )?.query_row([&tip.work_id], |row| row.get(0))?;
        if confirmed {
            Some((0.0, Some(0.0)))
        } else {
            round_effort(conn, tip.segment.clone())?
        }
    } else {
        None
    };
    Ok(Effort {
        avg_10_pct: averages(10)?,
        avg_50_pct: averages(50)?,
        avg_all_pct: averages(-1)?,
        current_work: current.map(|(work, _)| work),
        current_pct: current.and_then(|(_, pct)| pct),
    })
}

#[cfg(test)]
#[path = "db_tests.rs"]
mod tests;
