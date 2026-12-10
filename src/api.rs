use crate::db::{self, Block, Effort, MinerHistory, Share};
use serde::Serialize;

pub const NANOGRIN: f64 = 1_000_000_000.0;

#[derive(Clone, Serialize)]
pub struct Health {
    pub state: String,
    pub upstream_status: String,
    pub last_poll_at: Option<i64>,
    pub consecutive_failures: u32,
    pub native_syncing: bool,
    pub native_sync_status: String,
    pub pool_recovering: bool,
    pub native_peers: usize,
    pub pool_peers: usize,
}

impl Default for Health {
    fn default() -> Self {
        Self {
            state: "starting".into(),
            upstream_status: "starting".into(),
            last_poll_at: None,
            consecutive_failures: 0,
            native_syncing: false,
            native_sync_status: String::new(),
            pool_recovering: false,
            native_peers: 0,
            pool_peers: 0,
        }
    }
}

#[derive(Clone, Default, Serialize)]
pub struct Pool {
    pub name: String,
    pub pool_id: Option<String>,
    pub network: String,
    pub tip_id: Option<String>,
    pub share_height: Option<u64>,
    pub tip_timestamp: Option<i64>,
    pub tip_anchor_height: Option<u64>,
    pub anchor_lag: Option<i64>,
    pub share_difficulty: Option<u64>,
    pub grin_height: Option<u64>,
    pub grin_hash: Option<String>,
    pub grin_difficulty: Option<u64>,
    pub pool_gps: Option<f64>,
    pub grin_gps: Option<f64>,
    pub network_pct: Option<f64>,
    pub uncle_rate_pct: Option<f64>,
    pub avg_share_interval_secs: Option<f64>,
    pub effort: Effort,
    #[serde(skip)]
    pub share_graphs: Option<f64>,
    #[serde(skip)]
    pub subsidy_grin: f64,
}

impl Pool {
    pub fn with_tip(mut self, tip: Option<&Share>) -> Self {
        if let Some(tip) = tip {
            self.tip_id = Some(tip.work_id.clone());
            self.share_height = Some(tip.height);
            self.tip_timestamp = Some(tip.timestamp);
            self.tip_anchor_height = Some(tip.anchor_height);
            self.anchor_lag = self.grin_height.and_then(|height| {
                i64::try_from(i128::from(height) - i128::from(tip.anchor_height)).ok()
            });
            self.share_difficulty = self.share_difficulty.or(Some(tip.share_difficulty));
        }
        self
    }
}

#[derive(Clone, Default, PartialEq, Serialize)]
pub struct Window {
    pub available: bool,
    pub receipts: usize,
    pub receipt_limit: usize,
    pub total_units: u16,
    pub next_finder_units: u16,
    pub accounts: Vec<WindowAccount>,
}

#[derive(Clone, Default, PartialEq, Serialize)]
pub struct WindowAccount {
    pub account: String,
    pub shares: u32,
    pub units: u16,
    pub window_pct: f64,
    pub payable_pct: f64,
    pub estimated_grin: f64,
    pub estimated_gps: Option<f64>,
    pub forfeitures: Vec<String>,
}

#[derive(Clone, Default, Serialize)]
pub struct Shares {
    pub main: Vec<Share>,
    pub side: Vec<Share>,
}

#[derive(Clone, Default)]
pub struct Snapshot {
    pub archive_revision: u64,
    pub health: Health,
    pub pool: Pool,
    pub window: Window,
    pub shares: Shares,
    pub blocks: Vec<Block>,
    pub diagnostics: Diagnostics,
}

impl Snapshot {
    pub fn read(
        conn: &rusqlite::Connection,
        archive_revision: u64,
        health: Health,
        pool: Pool,
        window: Window,
    ) -> rusqlite::Result<Self> {
        let shares = Shares {
            main: db::recent_shares(conn, true)?,
            side: db::recent_shares(conn, false)?,
        };
        let tip = shares.main.first();
        let mut pool = pool.with_tip(tip);
        pool.effort = db::effort(conn, tip)?;
        let mut diagnostics = Diagnostics::with_live(&pool, &window, tip);
        diagnostics.update_health(&health);
        Ok(Self {
            archive_revision,
            health,
            pool,
            window,
            shares,
            blocks: db::recent_blocks(conn)?,
            diagnostics,
        })
    }
}

#[derive(Clone, Default, Serialize)]
pub struct Diagnostics {
    pub upstream_status: String,
    pub last_poll_at: Option<i64>,
    pub consecutive_failures: u32,
    pub node_state: String,
    pub native_syncing: bool,
    pub native_sync_status: String,
    pub pool_recovering: bool,
    pub pool_peers: usize,
    pub native_peers: usize,
    pub tip_height: Option<u64>,
    pub tip_timestamp: Option<i64>,
    pub tip_anchor_height: Option<u64>,
    pub grin_height: Option<u64>,
    pub anchor_lag: Option<i64>,
    pub avg_share_interval_secs: Option<f64>,
    pub window_uncle_rate_pct: Option<f64>,
    pub current_round_complete: Option<bool>,
    pub shares_1h: ShareCounts,
    pub shares_24h: ShareCounts,
    pub shares_all: ShareCounts,
    pub blocks_all: BlockCounts,
    pub blocks_24h: BlockCounts,
    pub total_confirmed_reward_grin: f64,
    pub missing_payouts_count: u64,
    pub active_window_forfeitures: WindowForfeitures,
    pub forfeitures_24h: Forfeitures,
    pub telemetry_24h: Vec<TelemetrySample>,
    pub telemetry_7d: Vec<TelemetryHour>,
    pub block_efforts: Vec<BlockEffort>,
}

impl Diagnostics {
    pub fn with_live(pool: &Pool, window: &Window, tip: Option<&Share>) -> Self {
        Self {
            tip_height: pool.share_height,
            tip_timestamp: pool.tip_timestamp,
            tip_anchor_height: pool.tip_anchor_height,
            grin_height: pool.grin_height,
            anchor_lag: pool.anchor_lag,
            avg_share_interval_secs: pool.avg_share_interval_secs,
            window_uncle_rate_pct: pool.uncle_rate_pct,
            current_round_complete: tip.map(|_| pool.effort.current_work.is_some()),
            active_window_forfeitures: WindowForfeitures::from(window),
            ..Self::default()
        }
    }

    pub fn update_health(&mut self, health: &Health) {
        self.upstream_status.clone_from(&health.upstream_status);
        self.last_poll_at = health.last_poll_at;
        self.consecutive_failures = health.consecutive_failures;
        self.node_state.clone_from(&health.state);
        self.native_syncing = health.native_syncing;
        self.native_sync_status
            .clone_from(&health.native_sync_status);
        self.pool_recovering = health.pool_recovering;
        self.pool_peers = health.pool_peers;
        self.native_peers = health.native_peers;
    }
}

#[derive(Clone, Default, Serialize)]
pub struct ShareCounts {
    pub main: u64,
    pub side: u64,
    pub side_rate_pct: f64,
}

#[derive(Clone, Default, Serialize)]
pub struct BlockCounts {
    pub confirmed: u64,
    pub pending: u64,
    pub orphaned: u64,
    pub orphan_rate_pct: f64,
}

#[derive(Clone, Default, Serialize)]
pub struct WindowForfeitures {
    pub accounts_affected: u64,
    pub count: u64,
}

impl From<&Window> for WindowForfeitures {
    fn from(window: &Window) -> Self {
        let mut result = Self::default();
        if window.available {
            for account in &window.accounts {
                if !account.forfeitures.is_empty() {
                    result.accounts_affected += 1;
                    result.count += account.forfeitures.len() as u64;
                }
            }
        }
        result
    }
}

#[derive(Clone, Default, Serialize)]
pub struct Forfeitures {
    pub rows: u64,
    pub total_forfeited_grin: f64,
}

#[derive(Clone, Default, Serialize)]
pub struct TelemetrySample {
    pub bucket: i64,
    pub timestamp: i64,
    pub pool_gps: Option<f64>,
    pub grin_gps: Option<f64>,
    pub share_difficulty: Option<u64>,
    pub uncle_rate_pct: Option<f64>,
    pub avg_share_interval_secs: Option<f64>,
    pub active_miners: Option<u64>,
    pub pool_peers: u64,
    pub native_peers: u64,
    pub anchor_lag: Option<i64>,
    pub window_forfeitures: Option<u64>,
}

#[derive(Clone, Default, Serialize)]
pub struct TelemetryHour {
    pub hour: i64,
    pub pool_gps: Option<f64>,
    pub pool_gps_min: Option<f64>,
    pub pool_gps_max: Option<f64>,
    pub pool_gps_samples: u64,
    pub grin_gps: Option<f64>,
    pub share_difficulty: Option<f64>,
    pub uncle_rate_pct: Option<f64>,
    pub avg_share_interval_secs: Option<f64>,
    pub active_miners: Option<f64>,
    pub pool_peers: f64,
    pub native_peers: f64,
    pub anchor_lag: Option<f64>,
    pub window_forfeitures: Option<f64>,
    pub samples: u64,
}

#[derive(Clone, Default, Serialize)]
pub struct BlockEffort {
    pub grin_height: u64,
    pub work_id: String,
    pub effort_pct: Option<f64>,
}

#[derive(Serialize)]
pub struct Miner<'a> {
    pub account: &'a str,
    pub window_available: bool,
    pub active_window: Option<&'a WindowAccount>,
    #[serde(flatten)]
    pub history: MinerHistory,
}

#[derive(Serialize)]
pub struct Error<'a> {
    pub error: &'a str,
}
